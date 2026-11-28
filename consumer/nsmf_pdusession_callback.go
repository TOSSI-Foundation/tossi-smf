// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0

package consumer

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
)

func postSMContextStatusNotification(ctx context.Context, uri string, request models.SmContextStatusNotification) (*http.Response, error) {
	payload, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}

	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, uri, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Accept", "application/problem+json")

	return http.DefaultClient.Do(httpRequest)
}

func SendSMContextStatusNotification(uri string) (*models.ProblemDetails, error) {
	if uri != "" {
		statusInfo := models.NewStatusInfo(models.RESOURCESTATUS_RELEASED)
		request := models.NewSmContextStatusNotification(*statusInfo)

		logger.CtxLog.Infow("Send SMContext Status Notification")
		httpResp, localErr := postSMContextStatusNotification(context.Background(), uri, *request)
		if httpResp != nil && httpResp.Body != nil {
			defer func() {
				if resCloseErr := httpResp.Body.Close(); resCloseErr != nil {
					logger.ConsumerLog.Errorw("SMContextNotification response body cannot close", "error", resCloseErr)
				}
			}()
		}

		if localErr == nil {
			if httpResp.StatusCode != http.StatusNoContent {
				return nil, openapi.ReportError("Send SMContextStatus Notification Failed")
			}

			logger.PduSessLog.Debugw("Send SMContextStatus Notification Success")
		} else if httpResp != nil {
			logger.PduSessLog.Warnw("Send SMContextStatus Notification Error", "status", httpResp.Status)
			return nil, localErr
		} else {
			logger.PduSessLog.Warnw("Http response is nil in comsumer API SMContextNotification")
			return nil, openapi.ReportError("Send SMContextStatus Notification Failed[%s]", localErr.Error())
		}
	}
	return nil, nil
}
