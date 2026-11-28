// SPDX-FileCopyrightText: 2025 Canonical Ltd

// SPDX-License-Identifier: Apache-2.0
//

package polling

import (
	"context"
	"encoding/json"
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"io"
	"net/http"
	"reflect"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/nfConfigApi"
	"github.com/mohae/deepcopy"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
)

const (
	initialPollingInterval = 5 * time.Second
	pollingMaxBackoff      = 40 * time.Second
	pollingBackoffFactor   = 2
	pollingPath            = "/nfconfig/session-management"
	contentTypeJSON        = "application/json"
)

type nfConfigPoller struct {
	currentSessionManagementConfig []nfConfigApi.SessionManagement
	client                         *http.Client
}

// StartPollingService initializes the polling service and starts it.
// The polling service continuously makes HTTP GET request to the webconsole and updates the network configuration
func StartPollingService(ctx context.Context, webuiUri string, registrationChan, contextUpdateChan chan<- []nfConfigApi.SessionManagement) {
	poller := nfConfigPoller{
		currentSessionManagementConfig: []nfConfigApi.SessionManagement{},
		client:                         &http.Client{Timeout: initialPollingInterval},
	}

	interval := initialPollingInterval
	pollingEndpoint := webuiUri + pollingPath
	logger.PollConfigLog.Infow("Started polling service on every", "polling_endpoint", pollingEndpoint, "initial_polling_interval", initialPollingInterval.String())

	handleUpdate := func(cfg []nfConfigApi.SessionManagement) {
		select {
		case registrationChan <- cfg:
		default:
			logger.PollConfigLog.Warnw("RegistrationChan full, dropping config")
		}
		select {
		case contextUpdateChan <- cfg:
		default:
			logger.PollConfigLog.Warnw("ContextUpdateChan full, dropping config")
		}
	}

	for {
		select {
		case <-ctx.Done():
			logger.PollConfigLog.Infow("NMS polling stopping")
			return
		case <-pollingIntervalAfter(interval):
			newSessionManagementConfig, err := fetchSessionManagementConfig(&poller, pollingEndpoint)
			if err != nil {
				interval = minDuration(interval*time.Duration(pollingBackoffFactor), pollingMaxBackoff)
				logger.PollConfigLog.Errorw("Polling error. Retrying", "interval", tossilog.Text(interval), "error", err)
				continue
			}
			interval = initialPollingInterval

			// only trigger callback if config changed
			if !reflect.DeepEqual(newSessionManagementConfig, poller.currentSessionManagementConfig) {
				logger.PollConfigLog.Infow("Session management configuration changed by the NMS", "config", fmt.Sprintf("%+v", newSessionManagementConfig))
				poller.currentSessionManagementConfig = deepcopy.Copy(newSessionManagementConfig).([]nfConfigApi.SessionManagement)
				handleUpdate(newSessionManagementConfig)
			} else {
				logger.PollConfigLog.Debugw("Session management config did not change", "new_session_management_config", tossilog.Lazy(newSessionManagementConfig))
			}
		}
	}
}

var fetchSessionManagementConfig = func(p *nfConfigPoller, endpoint string) ([]nfConfigApi.SessionManagement, error) {
	return p.fetchSessionManagementConfig(endpoint)
}

var pollingIntervalAfter = time.After

func (p *nfConfigPoller) fetchSessionManagementConfig(pollingEndpoint string) ([]nfConfigApi.SessionManagement, error) {
	ctx, cancel := context.WithTimeout(context.Background(), initialPollingInterval)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, pollingEndpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create HTTP request: %w", err)
	}
	req.Header.Set("Accept", contentTypeJSON)

	resp, err := p.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP GET %v failed: %w", pollingEndpoint, err)
	}
	defer resp.Body.Close()

	contentType := resp.Header.Get("Content-Type")
	if !strings.Contains(contentType, contentTypeJSON) {
		return nil, fmt.Errorf("unexpected Content-Type: got %s, want application/json", contentType)
	}

	switch resp.StatusCode {
	case http.StatusOK:
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("failed to read response body: %w", err)
		}

		var config []nfConfigApi.SessionManagement
		if err := json.Unmarshal(body, &config); err != nil {
			logger.PollConfigLog.Debugw("Session-management raw response", "body", body)
			return nil, fmt.Errorf("failed to parse JSON response: %w", err)
		}
		return config, nil

	case http.StatusBadRequest, http.StatusInternalServerError:
		return nil, fmt.Errorf("server returned %d error code", resp.StatusCode)
	default:
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
