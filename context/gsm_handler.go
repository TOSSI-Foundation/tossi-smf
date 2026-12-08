// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"

	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasConvert"
	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasMessage"
	"github.com/TOSSI-Foundation/tossi-smf/metrics"
)

func (smContext *SMContext) HandlePDUSessionEstablishmentRequest(req *nasMessage.PDUSessionEstablishmentRequest) error {
	// Retrieve PDUSessionID
	smContext.PDUSessionID = int32(req.GetPDUSessionID())

	// Retrieve PTI (Procedure transaction identity)
	smContext.Pti = req.GetPTI()

	// Handle PDUSessionType
	if req.PDUSessionType != nil {
		requestedPDUSessionType := req.GetPDUSessionTypeValue()
		if err := smContext.isAllowedPDUSessionType(requestedPDUSessionType); err != nil {
			smContext.SubCtxLog.Errorw("PDU session establishment request failed", "error", err)
			return err
		}
	} else {
		// Set to default supported PDU Session Type
		switch SMF_Self().SupportedPDUSessionType {
		case "IPv4":
			smContext.SelectedPDUSessionType = nasMessage.PDUSessionTypeIPv4
		case "IPv6":
			smContext.SelectedPDUSessionType = nasMessage.PDUSessionTypeIPv6
		case "IPv4v6":
			smContext.SelectedPDUSessionType = nasMessage.PDUSessionTypeIPv4IPv6
		case "Ethernet":
			smContext.SelectedPDUSessionType = nasMessage.PDUSessionTypeEthernet
		default:
			smContext.SelectedPDUSessionType = nasMessage.PDUSessionTypeIPv4
		}
	}

	if smContext.SelectedPDUSessionType == 0 {
		err := fmt.Errorf("selected PDU session type is not set")
		smContext.SubCtxLog.Errorw("PDU session establishment request failed", "error", err)
		return err
	}

	if req.ExtendedProtocolConfigurationOptions != nil {
		EPCOContents := req.GetExtendedProtocolConfigurationOptionsContents()
		protocolConfigurationOptions := nasConvert.NewProtocolConfigurationOptions()
		unmarshalErr := protocolConfigurationOptions.UnMarshal(EPCOContents)
		if unmarshalErr != nil {
			smContext.SubGsmLog.Errorw("Parsing PCO failed", "error", unmarshalErr)
		}
		smContext.SubGsmLog.Infow("Protocol Configuration Options")
		smContext.SubGsmLog.Infow("PDU session establishment request", "protocol_configuration_options", tossilog.Text(protocolConfigurationOptions))

		// Send MTU to UE always even if UE does not request it.
		// Preconfiguring MTU request flag.
		smContext.ProtocolConfigurationOptions.IPv4LinkMTURequest = true

		for _, container := range protocolConfigurationOptions.ProtocolOrContainerList {
			smContext.SubGsmLog.Debugw("Container ID", "protocol_or_container_id", tossilog.Lazy(container.ProtocolOrContainerID))
			smContext.SubGsmLog.Debugw("Container Length", "length_of_contents", tossilog.Lazy(container.LengthOfContents))
			switch container.ProtocolOrContainerID {
			case nasMessage.PCSCFIPv6AddressRequestUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type PCSCFIPv6AddressRequestUL")
			case nasMessage.IMCNSubsystemSignalingFlagUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type IMCNSubsystemSignalingFlagUL")
			case nasMessage.DNSServerIPv6AddressRequestUL:
				smContext.ProtocolConfigurationOptions.DNSIPv6Request = true
			case nasMessage.NotSupportedUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type NotSupportedUL")
			case nasMessage.MSSupportOfNetworkRequestedBearerControlIndicatorUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type MSSupportOfNetworkRequestedBearerControlIndicatorUL")
			case nasMessage.DSMIPv6HomeAgentAddressRequestUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type DSMIPv6HomeAgentAddressRequestUL")
			case nasMessage.DSMIPv6HomeNetworkPrefixRequestUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type DSMIPv6HomeNetworkPrefixRequestUL")
			case nasMessage.DSMIPv6IPv4HomeAgentAddressRequestUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type DSMIPv6IPv4HomeAgentAddressRequestUL")
			case nasMessage.IPAddressAllocationViaNASSignallingUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type IPAddressAllocationViaNASSignallingUL")
			case nasMessage.IPv4AddressAllocationViaDHCPv4UL:
				smContext.SubGsmLog.Infow("Didn't Implement container type IPv4AddressAllocationViaDHCPv4UL")
			case nasMessage.PCSCFIPv4AddressRequestUL:
				smContext.ProtocolConfigurationOptions.PCSCFIPv4Request = true
				smContext.SubGsmLog.Infow("PCSCFIPv4AddressRequestUL has been set true")
			case nasMessage.DNSServerIPv4AddressRequestUL:
				smContext.ProtocolConfigurationOptions.DNSIPv4Request = true
			case nasMessage.MSISDNRequestUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type MSISDNRequestUL")
			case nasMessage.IFOMSupportRequestUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type IFOMSupportRequestUL")
			case nasMessage.MSSupportOfLocalAddressInTFTIndicatorUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type MSSupportOfLocalAddressInTFTIndicatorUL")
			case nasMessage.PCSCFReSelectionSupportUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type PCSCFReSelectionSupportUL")
			case nasMessage.NBIFOMRequestIndicatorUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type NBIFOMRequestIndicatorUL")
			case nasMessage.NBIFOMModeUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type NBIFOMModeUL")
			case nasMessage.NonIPLinkMTURequestUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type NonIPLinkMTURequestUL")
			case nasMessage.APNRateControlSupportIndicatorUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type APNRateControlSupportIndicatorUL")
			case nasMessage.UEStatus3GPPPSDataOffUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type UEStatus3GPPPSDataOffUL")
			case nasMessage.ReliableDataServiceRequestIndicatorUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type ReliableDataServiceRequestIndicatorUL")
			case nasMessage.AdditionalAPNRateControlForExceptionDataSupportIndicatorUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type AdditionalAPNRateControlForExceptionDataSupportIndicatorUL")
			case nasMessage.PDUSessionIDUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type PDUSessionIDUL")
			case nasMessage.EthernetFramePayloadMTURequestUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type EthernetFramePayloadMTURequestUL")
			case nasMessage.UnstructuredLinkMTURequestUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type UnstructuredLinkMTURequestUL")
			case nasMessage.I5GSMCauseValueUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type 5GSMCauseValueUL")
			case nasMessage.QoSRulesWithTheLengthOfTwoOctetsSupportIndicatorUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type QoSRulesWithTheLengthOfTwoOctetsSupportIndicatorUL")
			case nasMessage.QoSFlowDescriptionsWithTheLengthOfTwoOctetsSupportIndicatorUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type QoSFlowDescriptionsWithTheLengthOfTwoOctetsSupportIndicatorUL")
			case nasMessage.LinkControlProtocolUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type LinkControlProtocolUL")
			case nasMessage.PushAccessControlProtocolUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type PushAccessControlProtocolUL")
			case nasMessage.ChallengeHandshakeAuthenticationProtocolUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type ChallengeHandshakeAuthenticationProtocolUL")
			case nasMessage.InternetProtocolControlProtocolUL:
				smContext.SubGsmLog.Infow("Didn't Implement container type InternetProtocolControlProtocolUL")
			case nasMessage.IPv4LinkMTURequestUL:
				smContext.SubGsmLog.Infow("IPv4LinkMTURequestUL received")
			default:
				smContext.SubGsmLog.Infow("Unknown Container ID", "protocol_or_container_id", container.ProtocolOrContainerID)
			}
		}
	}

	return nil
}

func (smContext *SMContext) HandlePDUSessionReleaseRequest(req *nasMessage.PDUSessionReleaseRequest) {
	smContext.SubGsmLog.Infow("Handle Pdu Session Release Request")

	// Retrieve PTI (Procedure transaction identity)
	smContext.Pti = req.GetPTI()

	smContext.SetReleaseTrigger(metrics.InitiatorUE, gsmCauseLabel(req.Cause5GSM))

	// Release UE IP Addr
	err := smContext.ReleaseUeIpAddr()
	if err != nil {
		smContext.SubGsmLog.Errorw("Release UE IP Addr failed", "error", err)
	}
}
