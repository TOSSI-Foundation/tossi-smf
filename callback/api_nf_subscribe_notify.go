// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0

package callback

import (
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"net/http"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/utils"
	"github.com/TOSSI-Foundation/Tossi-libs/util/httpwrapper"
	"github.com/gin-gonic/gin"
	"github.com/TOSSI-Foundation/tossi-smf/consumer"
	smfContext "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/producer"
)

func HTTPNfSubscriptionStatusNotify(c *gin.Context) {
	var nfSubscriptionStatusNotification models.NotificationData

	requestBody, err := c.GetRawData()
	if err != nil {
		logger.PduSessLog.Errorw("Get Request Body failed", "error", err)
		problemDetail := utils.ProblemDetailsSystemFailure(err.Error())
		c.JSON(http.StatusInternalServerError, problemDetail)
		return
	}

	err = openapi.Decode(&nfSubscriptionStatusNotification, requestBody, "application/json")
	if err != nil {
		problemDetail := "[Request Body] " + err.Error()
		rsp := utils.ProblemDetailsMalformedRequestSyntax(problemDetail)
		logger.PduSessLog.Errorw("NF subscription status notify failed", "problem_detail", tossilog.Text(problemDetail))
		c.JSON(http.StatusBadRequest, rsp)
		return
	}

	req := httpwrapper.NewRequest(c.Request, nfSubscriptionStatusNotification)

	rsp := producer.HandleNfSubscriptionStatusNotify(req)

	responseBody, err := openapi.SetBody(rsp.Body, "application/json")
	if err != nil {
		logger.PduSessLog.Errorw("Error fetching response", "http_nf_subscription_status_notify", err)
		problemDetails := utils.ProblemDetailsSystemFailure(err.Error())
		c.JSON(http.StatusInternalServerError, problemDetails)
	} else {
		c.Data(rsp.Status, "application/json", responseBody.Bytes())
		if nfSubscriptionStatusNotification.GetEvent() != models.NOTIFICATIONEVENTTYPE_NF_DEREGISTERED {
			return
		}
		nfProfile := nfSubscriptionStatusNotification.GetNfProfile()
		nfID := nfProfile.GetNfInstanceId()
		value, found := smfContext.SMF_Self().NfStatusSubscriptions.Load(nfID)
		if !found {
			logger.ConsumerLog.Warnw("No subscriptionId found for NF instance", "nf_instance", nfID)
			return
		}
		subID := value.(string)
		problem, err := consumer.SendRemoveSubscription(subID)
		if err != nil {
			logger.ConsumerLog.Errorw("Failed to remove NRF subscription", "subscription", subID, "error", err)
			return
		}
		if problem != nil {
			logger.ConsumerLog.Warnw("NRF responded with problem while removing", "subscription", subID, "problem", tossilog.Text(problem))
			return
		}
		smfContext.SMF_Self().NfStatusSubscriptions.Delete(nfID)
	}
}
