// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package logger

// Privacy-safe gin engine (identical file in every TossiCore NF of this project). It replaces
// github.com/TOSSI-Foundation/Tossi-libs/util/logger.NewGinWithZap, whose access log writes the raw request path
// and query: SBI paths carry SUPIs, SUCIs and other subscriber or session identifiers
// (/nudm-sdm/v2/{supi}, /nausf-auth/v1/ue-authentications/{authCtxId}, ...).

import (
	"net/http"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

// sbiServerDuration is the server-side SBI request duration: from the request entering the
// router to the handler's return (panics recovered as 5xx). Labels are bounded: the route
// TEMPLATE (or UnmatchedRoute), a normalised method and the status class; never a path, a
// query, a subscriber or an instance identifier. Outgoing (client) request durations are a
// different measurement and are not in this histogram.
var (
	sbiServerDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "sbi_server_request_duration_seconds",
		Help:    "Server-side SBI request handling time, by route template, method and status class (2xx, 3xx, 4xx, 5xx, cancelled).",
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	}, []string{"route", "method", "status_class"})
	registerSBIOnce sync.Once
)

// knownMethods bounds the method label.
var knownMethods = map[string]bool{
	http.MethodGet: true, http.MethodPost: true, http.MethodPut: true, http.MethodPatch: true,
	http.MethodDelete: true, http.MethodHead: true, http.MethodOptions: true,
}

// StatusClass is the bounded status label of a finished request.
func StatusClass(status int, cancelled bool) string {
	switch {
	case cancelled:
		return "cancelled"
	case status >= 500:
		return "5xx"
	case status >= 400:
		return "4xx"
	case status >= 300:
		return "3xx"
	default:
		return "2xx"
	}
}

func methodLabel(m string) string {
	if knownMethods[m] {
		return m
	}
	return "OTHER"
}

// UnmatchedRoute is logged for a request that matched no route: its raw path is never logged.
const UnmatchedRoute = "<unmatched>"

// NewGinWithZap returns a gin engine that observes sbi_server_request_duration_seconds and whose
// access log has the method, the matched route TEMPLATE
// (path parameters as {name}), the status, the duration and the number of handler errors; never
// the raw path, the query, headers, bodies or error texts. Panics are recovered and logged with
// the route template, the panic's type and the stack, never the panic's value.
func NewGinWithZap(l *zap.SugaredLogger) *gin.Engine {
	registerSBIOnce.Do(func() {
		if err := prometheus.Register(sbiServerDuration); err != nil {
			l.Warnf("sbi_server_request_duration_seconds not registered: %v", err)
		}
	})
	engine := gin.New()
	engine.Use(accessLog(l), recoverLog(l))
	return engine
}

// RouteTemplate is the matched route of a request as a template ("/x/{ueId}"), or UnmatchedRoute.
func RouteTemplate(c *gin.Context) string {
	route := c.FullPath()
	if route == "" {
		return UnmatchedRoute
	}
	segs := strings.Split(route, "/")
	for i, s := range segs {
		switch {
		case strings.HasPrefix(s, ":"):
			segs[i] = "{" + s[1:] + "}"
		case strings.HasPrefix(s, "*"):
			segs[i] = "{" + s[1:] + "...}"
		}
	}
	return strings.Join(segs, "/")
}

func accessLog(l *zap.SugaredLogger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		elapsed := time.Since(start)
		route := RouteTemplate(c)
		cancelled := c.Request.Context().Err() != nil
		sbiServerDuration.WithLabelValues(route, methodLabel(c.Request.Method), StatusClass(c.Writer.Status(), cancelled)).Observe(elapsed.Seconds())
		l.Infof("| %3d | %-7s | %s | %s | errors=%d",
			c.Writer.Status(), c.Request.Method, route, elapsed.Round(time.Microsecond), len(c.Errors))
	}
}

func recoverLog(l *zap.SugaredLogger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if p := recover(); p != nil {
				l.Errorf("panic (%T) in %s %s\n%s", p, c.Request.Method, RouteTemplate(c), debug.Stack())
				c.AbortWithStatus(http.StatusInternalServerError)
			}
		}()
		c.Next()
	}
}
