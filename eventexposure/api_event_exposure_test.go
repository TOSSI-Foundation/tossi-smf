// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package eventexposure

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/gin-gonic/gin"
)

// The routes as the SMF serves them: status codes, Location, and ProblemDetails media type.
func TestEventExposureRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	AddService(router)

	do := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
		if body != "" {
			request.Header.Set("Content-Type", "application/json")
		}
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
		return recorder
	}
	const collection = "/nsmf-event-exposure/v1/subscriptions"

	created := do(http.MethodPost, collection, `{"anyUeInd":true,"notifId":"corr-1",
		"notifUri":"http://127.0.0.1:1/nnwdaf-callback/v1/smf-events/corr-1",
		"eventSubs":[{"event":"PDU_SES_REL"}],"supportedFeatures":"30004"}`)
	if created.Code != http.StatusCreated {
		t.Fatalf("POST: %d %s", created.Code, created.Body)
	}
	var body models.NsmfEventExposure
	if err := json.Unmarshal(created.Body.Bytes(), &body); err != nil {
		t.Fatalf("201 body: %v", err)
	}
	location := created.Header().Get("Location")
	if body.GetSubId() == "" || !strings.HasSuffix(location, collection+"/"+body.GetSubId()) {
		t.Fatalf("Location %q, subId %q", location, body.GetSubId())
	}
	if body.GetSupportedFeatures() != "4" {
		t.Errorf("supportedFeatures %q, want 4", body.GetSupportedFeatures())
	}

	individual := collection + "/" + body.GetSubId()
	if got := do(http.MethodGet, individual, ""); got.Code != http.StatusOK {
		t.Errorf("GET: %d %s", got.Code, got.Body)
	}
	if got := do(http.MethodDelete, individual, ""); got.Code != http.StatusNoContent || got.Body.Len() != 0 {
		t.Errorf("DELETE: %d %q, want 204 without a body", got.Code, got.Body)
	}

	for _, tc := range []struct {
		name, method, path, body string
		status                   int
		cause                    string
	}{
		{"deleted", http.MethodDelete, individual, "", http.StatusNotFound, "SUBSCRIPTION_NOT_FOUND"},
		{"malformed", http.MethodPost, collection, `{"notifId":`, http.StatusBadRequest, "INVALID_MSG_FORMAT"},
		{
			"missing", http.MethodPost, collection, `{"anyUeInd":true,"notifId":"c","eventSubs":[{"event":"PDU_SES_REL"}]}`,
			http.StatusBadRequest, "MANDATORY_IE_MISSING",
		},
	} {
		got := do(tc.method, tc.path, tc.body)
		var problem models.ProblemDetails
		if err := json.Unmarshal(got.Body.Bytes(), &problem); err != nil {
			t.Errorf("%s: body %s: %v", tc.name, got.Body, err)
		}
		if got.Code != tc.status || problem.GetCause() != tc.cause {
			t.Errorf("%s: %d %s, want %d %s", tc.name, got.Code, got.Body, tc.status, tc.cause)
		}
		if ct := got.Header().Get("Content-Type"); ct != "application/problem+json" {
			t.Errorf("%s: Content-Type %q, want application/problem+json", tc.name, ct)
		}
	}
}
