// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"bytes"
	ctxt "context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasConvert"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/utils"
	"github.com/google/uuid"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
)

// Nsmf_EventExposure (TS 29.508) for the PDU session events the SMF observes:
//   - PDU_SES_EST, under the PduSessionStatus feature (§5.8, feature 3), when a session first
//     becomes active;
//   - PDU_SES_REL when an established session is released, with the DNN, session type and UE
//     address when PduSessionStatus is negotiated (§4.2.2.2 item 6);
//   - UE_IP_CH when a session's address is added (at establishment, adIpv4Addr) and released (at
//     release, reIpv4Addr) (§4.2.2.2 item 3): the SMF changes a session's address at no other time.
//
// UPF_INFO is accepted and not reported: it needs ServiceExperience or DnPerformance
// (features 17, 18), which this SMF does not support, and the response's supportedFeatures
// says so. QOS_MON is answered 501: its reports come from the UPF (§4.2.2.2 NOTE 3, TS 29.564).
// Other events, group subscriptions, periodic reporting, sampling and group reporting are
// answered 501.
//
// ERIR is not supported, so an immediate report (ImmeRep) is sent as notifications once the
// response has been written (§4.2.3.2).
//
// Each subscription has its own queue and sender, so a consumer that does not answer delays
// only its own notifications. Subscriptions are kept in memory only.

const (
	smfEventExposureRoot = "/nsmf-event-exposure/v1"
	// featurePduSessionStatus is feature 3: value 4 of the last hexadecimal digit (TS 29.571
	// Table 5.2.2-3).
	featurePduSessionStatus = 0x4
	eeNotifyQueueSize       = 256
	eeNotifyTimeout         = 10 * time.Second
	maxProblemBody          = 64 << 10
)

var supportedFeaturesPattern = regexp.MustCompile(`^[A-Fa-f0-9]*$`)

// acceptedSmfEvents are the events a subscription may ask for; see the comment at the top.
var acceptedSmfEvents = []models.SmfEvent{
	models.SMFEVENT_PDU_SES_EST, models.SMFEVENT_PDU_SES_REL, models.SMFEVENT_UE_IP_CH, models.SMFEVENT_UPF_INFO,
}

type smfEventSubscription struct {
	id               string
	body             models.NsmfEventExposure // as answered: subId, negotiated features
	pduSessionStatus bool
	// The fields below are guarded by eventExposure.mu.
	remaining *int32 // reports left, when maxReportNbr was given
	// established holds the sessions whose PDU_SES_EST went to this subscription, so the
	// immediate report and a session becoming active meanwhile do not both report one.
	established map[string]bool
	queue       chan models.NsmfEventExposureNotification
	expiry      *time.Timer
	closed      bool
}

type eventExposure struct {
	mu            sync.Mutex
	subscriptions map[string]*smfEventSubscription
	send          func(ctx ctxt.Context, uri string, n models.NsmfEventExposureNotification) (status int, cause string, err error)
}

var exposure = &eventExposure{subscriptions: map[string]*smfEventSubscription{}, send: postEventNotification}

// EnableEventExposure connects the producer to the SM contexts' events. service/init.go calls
// it when the SMF serves nsmf-event-exposure; without it no event is reported.
func EnableEventExposure() {
	smf_context.SetSmEventHook(exposure.raise)
}

// CreateEventExposureSubscription handles POST /subscriptions (TS 29.508 §4.2.3.2). It returns
// the created subscription, its URI, and the immediate report, which the caller runs once the
// response is on its way.
func CreateEventExposureSubscription(request models.NsmfEventExposure) (
	*models.NsmfEventExposure, string, func(), *models.ProblemDetails,
) {
	if problem := validateEventExposure(request); problem != nil {
		return nil, "", nil, problem
	}
	id := uuid.NewString()
	exposure.mu.Lock()
	subscription := exposure.add(id, request, nil)
	body := subscription.body
	exposure.mu.Unlock()
	immediate := func() {}
	if request.GetImmeRep() {
		immediate = func() { exposure.reportEstablished(subscription) }
	}
	return &body, eventExposureApiRoot() + "/subscriptions/" + id, immediate, nil
}

// GetEventExposureSubscription handles GET /subscriptions/{subId}.
func GetEventExposureSubscription(id string) (*models.NsmfEventExposure, *models.ProblemDetails) {
	exposure.mu.Lock()
	defer exposure.mu.Unlock()
	subscription := exposure.live(id)
	if subscription == nil {
		return nil, subscriptionNotFound()
	}
	body := subscription.body
	return &body, nil
}

// ReplaceEventExposureSubscription handles PUT /subscriptions/{subId} (TS 29.508 §4.2.3.3). Like
// create, it returns the immediate report for the caller to run after the response.
func ReplaceEventExposureSubscription(id string, request models.NsmfEventExposure) (
	*models.NsmfEventExposure, func(), *models.ProblemDetails,
) {
	if problem := validateEventExposure(request); problem != nil {
		return nil, nil, problem
	}
	exposure.mu.Lock()
	old := exposure.live(id)
	if old == nil {
		exposure.mu.Unlock()
		return nil, nil, subscriptionNotFound()
	}
	exposure.remove(old)
	subscription := exposure.add(id, request, old.established)
	body := subscription.body
	exposure.mu.Unlock()
	immediate := func() {}
	// Only events newly added are reported immediately (§4.2.3.3 NOTE 3).
	if request.GetImmeRep() && (!old.pduSessionStatus || !subscribesTo(old.body, models.SMFEVENT_PDU_SES_EST)) {
		immediate = func() { exposure.reportEstablished(subscription) }
	}
	return &body, immediate, nil
}

// DeleteEventExposureSubscription handles DELETE /subscriptions/{subId} (TS 29.508 §4.2.4.2).
func DeleteEventExposureSubscription(id string) *models.ProblemDetails {
	exposure.mu.Lock()
	defer exposure.mu.Unlock()
	subscription := exposure.live(id)
	if subscription == nil {
		return subscriptionNotFound()
	}
	exposure.remove(subscription)
	return nil
}

// add stores a subscription and starts its sender and expiry. e.mu is held.
func (e *eventExposure) add(id string, request models.NsmfEventExposure, established map[string]bool) *smfEventSubscription {
	subscription := newSmfEventSubscription(id, request)
	subscription.established = map[string]bool{}
	for ref := range established {
		subscription.established[ref] = true
	}
	subscription.queue = make(chan models.NsmfEventExposureNotification, eeNotifyQueueSize)
	if expiry := subscription.body.Expiry; expiry != nil {
		subscription.expiry = time.AfterFunc(time.Until(*expiry), func() {
			e.mu.Lock()
			defer e.mu.Unlock()
			if e.subscriptions[id] == subscription {
				e.remove(subscription)
			}
		})
	}
	e.subscriptions[id] = subscription
	go e.run(subscription, subscription.body.NotifUri)
	return subscription
}

// live returns a subscription that has not expired, removing one that has. e.mu is held.
func (e *eventExposure) live(id string) *smfEventSubscription {
	subscription, ok := e.subscriptions[id]
	if !ok {
		return nil
	}
	if expiry := subscription.body.Expiry; expiry != nil && !time.Now().Before(*expiry) {
		e.remove(subscription)
		return nil
	}
	return subscription
}

// remove deletes a subscription and stops its sender once the queued notifications are sent.
// e.mu is held.
func (e *eventExposure) remove(subscription *smfEventSubscription) {
	if e.subscriptions[subscription.id] == subscription {
		delete(e.subscriptions, subscription.id)
	}
	if subscription.closed {
		return
	}
	subscription.closed = true
	if subscription.expiry != nil {
		subscription.expiry.Stop()
	}
	close(subscription.queue)
}

func newSmfEventSubscription(id string, request models.NsmfEventExposure) *smfEventSubscription {
	body := request
	body.SetSubId(id)
	body.EventSubs = slices.Clone(request.EventSubs)
	// What was asked for is not reported back as a notification (eventNotifs is ERIR's).
	body.EventNotifs = nil
	subscription := &smfEventSubscription{id: id}
	if request.SupportedFeatures != nil {
		// TS 29.500 §6.6.2: the features both ends support. Only PduSessionStatus is supported here.
		requested := *request.SupportedFeatures
		negotiated := "0"
		if requested != "" {
			// validateEventExposure has checked that it is hexadecimal.
			last, err := strconv.ParseUint(requested[len(requested)-1:], 16, 8)
			if err == nil && last&featurePduSessionStatus != 0 {
				negotiated = strconv.FormatUint(featurePduSessionStatus, 16)
				subscription.pduSessionStatus = true
			}
		}
		body.SetSupportedFeatures(negotiated)
	}
	if request.MaxReportNbr != nil {
		remaining := *request.MaxReportNbr
		subscription.remaining = &remaining
	}
	subscription.body = body
	return subscription
}

// validateEventExposure checks what the SMF needs to serve a subscription.
func validateEventExposure(request models.NsmfEventExposure) *models.ProblemDetails {
	switch {
	case request.NotifUri == "":
		return mandatoryIeProblem(utils.CauseMandatoryIeMissing, "/notifUri", "notifUri is missing")
	case request.NotifId == "":
		return mandatoryIeProblem(utils.CauseMandatoryIeMissing, "/notifId", "notifId is missing")
	case len(request.EventSubs) == 0:
		return mandatoryIeProblem(utils.CauseMandatoryIeMissing, "/eventSubs", "eventSubs is missing")
	case request.SupportedFeatures != nil && !supportedFeaturesPattern.MatchString(*request.SupportedFeatures):
		return mandatoryIeProblem(utils.CauseMandatoryIeIncorrect, "/supportedFeatures", "not a hexadecimal string")
	}
	targets := 0
	for _, set := range []bool{request.Supi != nil, request.Gpsi != nil, request.GetAnyUeInd(), request.GroupId != nil} {
		if set {
			targets++
		}
	}
	if targets != 1 {
		return mandatoryIeProblem(utils.CauseMandatoryIeIncorrect, "/supi",
			"exactly one of supi, gpsi, groupId and anyUeInd=true is required")
	}
	switch {
	case request.GroupId != nil:
		return utils.ProblemDetailsNotImplemented("subscriptions for a group of UEs are not supported")
	case request.NotifMethod != nil && *request.NotifMethod == models.NOTIFICATIONMETHOD_PERIODIC:
		return utils.ProblemDetailsNotImplemented("periodic reporting is not supported")
	case request.SampRatio != nil:
		return utils.ProblemDetailsNotImplemented("sampling is not supported")
	case request.GrpRepTime != nil:
		return utils.ProblemDetailsNotImplemented("group reporting is not supported")
	}
	for i, eventSub := range request.EventSubs {
		if !slices.Contains(acceptedSmfEvents, eventSub.Event) {
			return utils.ProblemDetailsNotImplemented(fmt.Sprintf("event %s (eventSubs/%d) is not supported", eventSub.Event, i))
		}
	}
	return nil
}

func mandatoryIeProblem(cause, param, detail string) *models.ProblemDetails {
	problem := utils.ProblemDetailsWithInvalidParams("Bad request", http.StatusBadRequest, detail,
		[]models.InvalidParam{{Param: param, Reason: &detail}})
	problem.SetCause(cause)
	return problem
}

func subscriptionNotFound() *models.ProblemDetails {
	return utils.ProblemDetailsWithCause("Subscription not found", http.StatusNotFound,
		"no such event exposure subscription", utils.CauseSubscriptionNotFound)
}

func eventExposureApiRoot() string {
	self := smf_context.SMF_Self()
	return fmt.Sprintf("%s://%s%s", self.URIScheme, net.JoinHostPort(self.RegisterIPv4, strconv.Itoa(self.SBIPort)),
		smfEventExposureRoot)
}

func subscribesTo(body models.NsmfEventExposure, event models.SmfEvent) bool {
	return slices.ContainsFunc(body.EventSubs, func(e models.EventSubscriptionSmf) bool { return e.Event == event })
}

// reports says whether subscription reports event. The body is not changed once stored (a
// replacement is a new subscription), so this needs no lock.
func (subscription *smfEventSubscription) reports(event smf_context.SmEvent) bool {
	body := subscription.body
	if !subscribesTo(body, event.Event) || (event.Event == models.SMFEVENT_PDU_SES_EST && !subscription.pduSessionStatus) {
		return false
	}
	switch {
	case body.GetAnyUeInd():
	case body.Supi != nil:
		if *body.Supi != event.Supi {
			return false
		}
	case body.Gpsi != nil:
		if *body.Gpsi != event.Gpsi {
			return false
		}
	default:
		return false
	}
	// The DNN exactly, as the SMF matches DNNs elsewhere; the SD as a hexadecimal number
	// (TS 29.571 Snssai, pattern ^[A-Fa-f0-9]{6}$).
	if body.Dnn != nil && *body.Dnn != event.Dnn {
		return false
	}
	if body.Snssai != nil && (event.Snssai == nil ||
		body.Snssai.Sst != event.Snssai.Sst || !strings.EqualFold(body.Snssai.GetSd(), event.Snssai.GetSd())) {
		return false
	}
	return body.PduSeId == nil || *body.PduSeId == event.PDUSessionID
}

// eventNotification is one event as subscription is to see it (§4.2.2.2).
func (subscription *smfEventSubscription) eventNotification(event smf_context.SmEvent) models.EventNotificationSmf {
	notification := models.EventNotificationSmf{Event: event.Event, TimeStamp: event.At}
	notification.SetPduSeId(event.PDUSessionID)
	if subscription.body.GetAnyUeInd() {
		// Items 8 and 9: the UE is named when the subscription is not for one UE.
		notification.SetSupi(event.Supi)
		if event.Gpsi != "" {
			notification.SetGpsi(event.Gpsi)
		}
	}
	if event.Event == models.SMFEVENT_UE_IP_CH {
		// Item 3: the address added or released, nothing else of the session's state.
		if event.IPReleased {
			notification.SetReIpv4Addr(event.IPv4.String())
		} else {
			notification.SetAdIpv4Addr(event.IPv4.String())
		}
		return notification
	}
	if subscription.pduSessionStatus {
		notification.SetDnn(event.Dnn)
		notification.SetPduSessType(nasConvert.PDUSessionTypeToModels(event.PDUSessionType))
		if event.IPv4 != nil {
			notification.SetIpv4Addr(event.IPv4.String())
		}
	}
	return notification
}

// raise is the SM contexts' event hook: it queues the event for every subscription that
// reports it. It runs with the session's event state locked.
func (e *eventExposure) raise(event smf_context.SmEvent) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, subscription := range e.subscriptions {
		if e.live(subscription.id) == nil || !subscription.reports(event) {
			continue
		}
		switch event.Event {
		case models.SMFEVENT_PDU_SES_EST:
			if subscription.established[event.Ref] {
				continue
			}
			subscription.established[event.Ref] = true
		case models.SMFEVENT_PDU_SES_REL:
			delete(subscription.established, event.Ref)
		}
		e.enqueue(subscription, subscription.eventNotification(event))
	}
}

// reportEstablished sends the immediate report of PDU_SES_EST: one notification for each session
// already established (§4.2.3.2 NOTE 6) that was not reported to the subscription yet.
func (e *eventExposure) reportEstablished(subscription *smfEventSubscription) {
	if !subscription.pduSessionStatus || !subscribesTo(subscription.body, models.SMFEVENT_PDU_SES_EST) {
		return
	}
	smf_context.RangeEstablishedSessions(func(event smf_context.SmEvent) {
		if !subscription.reports(event) {
			return
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.live(subscription.id) != subscription || subscription.established[event.Ref] {
			return
		}
		subscription.established[event.Ref] = true
		e.enqueue(subscription, subscription.eventNotification(event))
	})
}

// enqueue queues one notification and counts it against the subscription's reports; the last
// one, or the only one of a one-time subscription, ends it. e.mu is held.
func (e *eventExposure) enqueue(subscription *smfEventSubscription, event models.EventNotificationSmf) {
	notification := models.NsmfEventExposureNotification{
		NotifId: subscription.body.NotifId, EventNotifs: []models.EventNotificationSmf{event},
	}
	select {
	case subscription.queue <- notification:
	default:
		logger.EventExposureLog.Warnw("Notification queue of subscription full, dropped", "id", subscription.id, "event", event.Event)
		return
	}
	oneTime := subscription.body.NotifMethod != nil && *subscription.body.NotifMethod == models.NOTIFICATIONMETHOD_ONE_TIME
	if subscription.remaining != nil {
		*subscription.remaining--
	}
	if oneTime || (subscription.remaining != nil && *subscription.remaining <= 0) {
		e.remove(subscription)
	}
}

// run sends a subscription's notifications in order until it is removed and its queue drained.
func (e *eventExposure) run(subscription *smfEventSubscription, notifyURI string) {
	for notification := range subscription.queue {
		ctx, cancel := ctxt.WithTimeout(ctxt.Background(), eeNotifyTimeout)
		status, cause, err := e.send(ctx, notifyURI, notification)
		cancel()
		switch {
		case err != nil:
			logger.EventExposureLog.Warnw("Event notification for subscription to failed", "id", subscription.id, "notify_uri", notifyURI, "error", err)
		case status == http.StatusNotFound && cause == utils.CauseSubscriptionNotFound:
			// The consumer no longer knows the subscription. TS 29.508 has no rule for this;
			// TS 29.518 §5.3.2.4.1 has the AMF end the subscription, and so does this SMF, when
			// the consumer says so: a 404 without that cause (a proxy, a wrong path) does not.
			logger.EventExposureLog.Infow("Consumer answered 404, terminating event subscription", "cause", cause, "id", subscription.id)
			e.mu.Lock()
			e.remove(subscription)
			e.mu.Unlock()
		case status >= http.StatusMultipleChoices:
			logger.EventExposureLog.Warnw("Event notification for subscription to answered", "id", subscription.id, "notify_uri", notifyURI, "status", status, "cause", cause)
		}
	}
}

// EncodeEventExposure encodes an Nsmf_EventExposure body. The generated models declare their
// nullable members (ueIpAddr, trafCorreInfo, sourceTraRouting, ...) without omitempty and have no
// MarshalJSON of their own, so encoding/json writes every unset one as an explicit null, which
// the TS 29.508 schemas reject. They are dropped here; this SMF never means to send a null.
func EncodeEventExposure(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var document any
	if err := decoder.Decode(&document); err != nil {
		return nil, err
	}
	return json.Marshal(dropNulls(document))
}

func dropNulls(v any) any {
	switch value := v.(type) {
	case map[string]any:
		for key, member := range value {
			if member == nil {
				delete(value, key)
				continue
			}
			value[key] = dropNulls(member)
		}
	case []any:
		for i, element := range value {
			value[i] = dropNulls(element)
		}
	}
	return v
}

var eeNotifyClient = &http.Client{Timeout: eeNotifyTimeout}

// postEventNotification POSTs a notification to notifUri (§4.2.2). It returns the status and,
// for an error carrying ProblemDetails, its cause; 307/308 are followed by the client.
func postEventNotification(ctx ctxt.Context, notifyURI string, notification models.NsmfEventExposureNotification) (
	int, string, error,
) {
	body, err := EncodeEventExposure(notification)
	if err != nil {
		return 0, "", err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, notifyURI, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, application/problem+json")
	response, err := eeNotifyClient.Do(request)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = response.Body.Close() }()
	var cause string
	if response.StatusCode >= http.StatusBadRequest {
		var problem models.ProblemDetails
		if raw, readErr := io.ReadAll(io.LimitReader(response.Body, maxProblemBody)); readErr == nil &&
			json.Unmarshal(raw, &problem) == nil {
			cause = problem.GetCause()
		}
	}
	return response.StatusCode, cause, nil
}
