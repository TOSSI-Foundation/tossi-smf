// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package qos

import (
	"bytes"
	"encoding/binary"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"net"
	"strconv"
	"strings"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
)

const (
	OperationCodeCreateNewQoSRule                                   uint8 = 1
	OperationCodeDeleteExistingQoSRule                              uint8 = 2
	OperationCodeModifyExistingQoSRuleAndAddPacketFilters           uint8 = 3
	OperationCodeModifyExistingQoSRuleAndReplaceAllPacketFilters    uint8 = 4
	OperationCodeModifyExistingQoSRuleAndDeletePacketFilters        uint8 = 5
	OperationCodeModifyExistingQoSRuleWithoutModifyingPacketFilters uint8 = 6
)

const (
	PacketFilterDirectionDownlink      uint8 = 1
	PacketFilterDirectionUplink        uint8 = 2
	PacketFilterDirectionBidirectional uint8 = 3
)

const (
	// DQR is the "Delete QoS Rule" flag (TS 24.501). It must be set when encoding
	// OperationCodeDeleteExistingQoSRule.
	DefaultDQR uint8 = 1

	// QFI is not included for delete (see MarshalBinary), keep as zero for clarity.
	DefaultQFI uint8 = 0
)

// TS 24.501 Table 9.11.4.13.1
const (
	PFComponentTypeMatchAll                       uint8 = 0x01
	PFComponentTypeIPv4RemoteAddress              uint8 = 0x10
	PFComponentTypeIPv4LocalAddress               uint8 = 0x11
	PFComponentTypeIPv6RemoteAddress              uint8 = 0x21
	PFComponentTypeIPv6LocalAddress               uint8 = 0x23
	PFComponentTypeProtocolIdentifierOrNextHeader uint8 = 0x30
	PFComponentTypeSingleLocalPort                uint8 = 0x40
	PFComponentTypeLocalPortRange                 uint8 = 0x41
	PFComponentTypeSingleRemotePort               uint8 = 0x50
	PFComponentTypeRemotePortRange                uint8 = 0x51
	PFComponentTypeSecurityParameterIndex         uint8 = 0x60
	PFComponentTypeTypeOfServiceOrTrafficClass    uint8 = 0x70
	PFComponentTypeFlowLabel                      uint8 = 0x80
	PFComponentTypeDestinationMACAddress          uint8 = 0x81
	PFComponentTypeSourceMACAddress               uint8 = 0x82
	PFComponentType8021Q_CTAG_VID                 uint8 = 0x83
	PFComponentType8021Q_STAG_VID                 uint8 = 0x84
	PFComponentType8021Q_CTAG_PCPOrDEI            uint8 = 0x85
	PFComponentType8021Q_STAG_PCPOrDEI            uint8 = 0x86
	PFComponentTypeEthertype                      uint8 = 0x87
)

const (
	PacketFilterIdBitmask uint8 = 0x0f
)

type IPFilterRulePortRange struct {
	lowLimit  string
	highLimit string
}

type IPFilterRuleIpAddrV4 struct {
	addr string
	mask string
}

type IPFilterRule struct {
	protoId                string
	sPort, dPort           string
	sPortRange, dPortRange IPFilterRulePortRange
	sAddrv4, dAddrv4       IPFilterRuleIpAddrV4
}

type PacketFilterComponent struct {
	ComponentValue []byte
	ComponentType  uint8
}

type PacketFilter struct {
	Content       []PacketFilterComponent
	Direction     uint8
	Identifier    uint8 // only 0-15
	ContentLength uint8
}

type QosRule struct {
	PacketFilterList []PacketFilter
	Identifier       uint8 // 0 0 0 0 0 0 0 1	QRI 1 to 1 1 1 1 1 1 1 1	QRI 255
	OperationCode    uint8
	DQR              uint8
	Segregation      uint8
	Precedence       uint8
	QFI              uint8
	Length           uint8
}

func BuildAddDefaultQosRule(defQFI uint8) *QosRule {
	defQosRule := &QosRule{
		Identifier:    255,
		DQR:           0x00,
		OperationCode: OperationCodeCreateNewQoSRule,
		Precedence:    255,
		QFI:           defQFI,
		PacketFilterList: []PacketFilter{
			{
				Identifier: 255,
				Direction:  PacketFilterDirectionBidirectional,
			},
		},
	}

	defPfc := PacketFilterComponent{
		ComponentType: PFComponentTypeMatchAll,
		// ComponentValue: NA for Match All
	}
	defQosRule.PacketFilterList[0].Content = []PacketFilterComponent{defPfc}
	defQosRule.PacketFilterList[0].ContentLength = 0x01

	return defQosRule
}

func BuildQosRules(smPolicyUpdates *PolicyUpdate) QoSRules {
	qosRules := QoSRules{}

	smPolicyDecision := smPolicyUpdates.SmPolicyDecision
	pccRulesUpdate := smPolicyUpdates.PccRuleUpdate

	// New Rules to be added
	if pccRulesUpdate != nil && pccRulesUpdate.add != nil {
		for pccRuleName, pccRuleVal := range pccRulesUpdate.add {
			logger.QosLog.Infow("Building QoS Rule from PCC rule", "pcc_rule_name", pccRuleName)
			if len(pccRuleVal.GetRefQosData()) == 0 {
				logger.QosLog.Warnw("Skip QoS rule build for PCC rule: missing QoS reference", "pcc_rule_name", pccRuleName)
				continue
			}
			refQosData := GetQoSDataFromPolicyDecision(smPolicyDecision, pccRuleVal.RefQosData[0])
			qosRule := BuildAddQoSRuleFromPccRule(pccRuleVal, refQosData, OperationCodeCreateNewQoSRule)
			if qosRule == nil {
				logger.QosLog.Warnw("Skip QoS rule build for PCC rule: no QoS data, or no flows to build packet filters", "pcc_rule_name", pccRuleName)
				continue
			}
			qosRules = append(qosRules, *qosRule)
		}
	}

	if pccRulesUpdate != nil && pccRulesUpdate.mod != nil {
		for pccRuleName, pccRuleVal := range pccRulesUpdate.mod {
			logger.QosLog.Infow("Building QoS Rule from modified PCC rule", "pcc_rule_name", pccRuleName)
			if len(pccRuleVal.GetRefQosData()) == 0 {
				logger.QosLog.Warnw("Skip QoS rule modify for PCC rule: missing QoS reference", "pcc_rule_name", pccRuleName)
				continue
			}
			refQosData := GetQoSDataFromPolicyDecision(smPolicyDecision, pccRuleVal.RefQosData[0])
			qosRule := BuildModifyQosRuleFromPccRule(pccRuleVal, refQosData, OperationCodeModifyExistingQoSRuleAndReplaceAllPacketFilters)
			if qosRule == nil {
				logger.QosLog.Warnw("Skip QoS rule modify for PCC rule: no QoS data, or no flows to build packet filters", "pcc_rule_name", pccRuleName)
				continue
			}
			qosRules = append(qosRules, *qosRule)
		}
	}

	// Rules to be deleted
	if pccRulesUpdate != nil && pccRulesUpdate.del != nil {
		for id := range pccRulesUpdate.del {
			logger.QosLog.Infow("Building delete QoS Rule for PCC rule", "id", id)

			qosRule := BuildDeleteQosRuleFromPccRule(id)
			if qosRule != nil {
				qosRules = append(qosRules, *qosRule)
			}
		}
	}
	return qosRules
}

// BuildQosRulesPDUMod constructs a list of QoS rules for a PDU Session Modification Command
// based on policy updates (add, modify, delete) from the SM Policy Decision.
// It returns a slice of QoSRules ready to be encoded in NAS messages.
func BuildQosRulesPDUMod(smPolicyUpdates *PolicyUpdate) QoSRules {
	qosRules := QoSRules{}

	// Extract the SM Policy Decision and PCC Rule updates
	smPolicyDecision := smPolicyUpdates.SmPolicyDecision
	pccRulesUpdate := smPolicyUpdates.PccRuleUpdate

	// ===============================
	// Add new QoS rules
	// ===============================
	if pccRulesUpdate != nil && pccRulesUpdate.add != nil {
		for pccRuleName, pccRuleVal := range pccRulesUpdate.add {
			logger.QosLog.Infow("Building QoS Rule from PCC rule", "pcc_rule_name", pccRuleName)

			if len(pccRuleVal.GetRefQosData()) == 0 {
				logger.QosLog.Warnw("Skip QoS rule build for PCC rule: missing QoS reference", "pcc_rule_name", pccRuleName)
				continue
			}
			// Get reference QoS data from SM Policy Decision using the RefQosData index
			refQosData := GetQoSDataFromPolicyDecision(smPolicyDecision, pccRuleVal.RefQosData[0])

			// Build a new QoS rule from the PCC rule and reference QoS data
			qosRule := BuildAddQoSRuleFromPccRule(pccRuleVal, refQosData, OperationCodeCreateNewQoSRule)
			if qosRule == nil {
				logger.QosLog.Warnw("Skip QoS rule build for PCC rule: no QoS data, or no flows to build packet filters", "pcc_rule_name", pccRuleName)
				continue
			}
			// Append the constructed rule to the list
			qosRules = append(qosRules, *qosRule)
		}
	}

	// ===============================
	// Modify existing QoS rules
	// ===============================
	if pccRulesUpdate != nil && pccRulesUpdate.mod != nil {
		for pccRuleName, pccRuleVal := range pccRulesUpdate.mod {
			logger.QosLog.Infow("Building QoS Rule from modified PCC rule", "pcc_rule_name", pccRuleName)

			// Get reference QoS data for modification
			if len(pccRuleVal.GetRefQosData()) == 0 {
				logger.QosLog.Warnw("Skip QoS rule modify for PCC rule: missing QoS reference", "pcc_rule_name", pccRuleName)
				continue
			}
			refQosData := GetQoSDataFromPolicyDecision(smPolicyDecision, pccRuleVal.RefQosData[0])

			// Build a QoS rule for modification (OperationCode can be same as create depending on implementation)
			qosRule := BuildModifyQosRuleFromPccRule(pccRuleVal, refQosData, OperationCodeModifyExistingQoSRuleAndReplaceAllPacketFilters)
			if qosRule == nil {
				logger.QosLog.Warnw("Skip QoS rule modify for PCC rule: no QoS data, or no flows to build packet filters", "pcc_rule_name", pccRuleName)
				continue
			}

			// Append modified rule to the list
			qosRules = append(qosRules, *qosRule)
		}
	}

	// ===============================
	//  Delete QoS rules
	// ===============================
	if pccRulesUpdate != nil && pccRulesUpdate.del != nil {
		for id, pccRuleName := range pccRulesUpdate.del {
			logger.QosLog.Infow("Processing PCC rule deletion: ID='', Rule", "id", id, "pcc_rule_name", tossilog.Text(pccRuleName))

			// Build a delete QoS rule based on the PCC rule ID
			qosRule := BuildDeleteQosRuleFromPccRule(id)

			// Only append if the rule was successfully created
			if qosRule != nil {
				qosRules = append(qosRules, *qosRule)

				logger.QosLog.Infow("Built Delete QoS Rule -> Identifier", "identifier", qosRule.Identifier, "operation_code", qosRule.OperationCode, "dqr", qosRule.DQR, "qfi", qosRule.QFI)
			} else {
				logger.QosLog.Warnw("Skipping QoS rule build for PCC rule ID='' (nil returned)", "id", id)
			}
		}

		for i, qr := range qosRules {
			logger.QosLog.Infow("Final QoS Rule -> Identifier", "i", i, "identifier", qr.Identifier, "operation_code", qr.OperationCode, "dqr", qr.DQR, "qfi", qr.QFI)
		}

		logger.QosLog.Infow("Total delete QoS Rules built", "qos_rules_count", len(qosRules))
	}

	// Return the complete list of QoS rules (added, modified, deleted)
	return qosRules
}

func BuildAddQoSRuleFromPccRule(pccRule *models.PccRule, qosData *models.QosData, pccRuleOpCode uint8) *QosRule {
	if pccRule == nil || qosData == nil {
		return nil
	}

	// A rule that names no flows carries no packet filters, and a rule that creates or replaces
	// all of them without one is not a rule the UE can install (TS 24.501 subclause 9.11.4.13).
	// The user plane refuses the same shape -- BuildCreatePdrFromPccRule has no flow to build a
	// PDI from -- so building it here would announce to the UE a rule nothing enforces.
	if len(pccRule.FlowInfos) == 0 {
		return nil
	}

	qRule := QosRule{
		Identifier:    GetQosRuleIdFromPccRuleId(pccRule.GetPccRuleId()),
		DQR:           btou(qosData.GetDefQosFlowIndication()),
		OperationCode: pccRuleOpCode,
		Precedence:    uint8(pccRule.GetPrecedence()),
		QFI:           GetQosFlowIdFromQosId(qosData.GetQosId()),
	}

	qRule.BuildPacketFilterListFromPccRule(pccRule)

	return &qRule
}

// BuildModifyQosRuleFromPccRule constructs a QoSRule modification based on
// PCC rule updates and QoS data.
func BuildModifyQosRuleFromPccRule(pccRule *models.PccRule, qosData *models.QosData, pccRuleOpCode uint8) *QosRule {
	if pccRule == nil || qosData == nil {
		return nil
	}

	// A rule that names no flows carries no packet filters, and a rule that creates or replaces
	// all of them without one is not a rule the UE can install (TS 24.501 subclause 9.11.4.13).
	// The user plane refuses the same shape -- BuildCreatePdrFromPccRule has no flow to build a
	// PDI from -- so building it here would announce to the UE a rule nothing enforces.
	if len(pccRule.FlowInfos) == 0 {
		return nil
	}

	qRule := QosRule{
		Identifier:    GetQosRuleIdFromPccRuleId(pccRule.GetPccRuleId()),
		DQR:           0,
		OperationCode: pccRuleOpCode,
		Precedence:    uint8(pccRule.GetPrecedence()),
		QFI:           GetQosFlowIdFromQosId(qosData.GetQosId()),
	}

	// Only build packet filter list if the operation involves packet filter changes
	switch pccRuleOpCode {
	case OperationCodeModifyExistingQoSRuleAndAddPacketFilters,
		OperationCodeModifyExistingQoSRuleAndReplaceAllPacketFilters,
		OperationCodeModifyExistingQoSRuleAndDeletePacketFilters:
		qRule.BuildPacketFilterListFromPccRule(pccRule)
	case OperationCodeModifyExistingQoSRuleWithoutModifyingPacketFilters:
		// No packet filter changes needed
	}

	return &qRule
}

// BuildDeleteQosRuleFromPccRule constructs a QoSRule deletion request for a given PCC rule.
// This is used when the PCC rule is removed and the corresponding QoS rule
// needs to be deleted.
func BuildDeleteQosRuleFromPccRule(pccRuleId string) *QosRule {
	if pccRuleId == "" {
		logger.QosLog.Warnw("BuildDeleteQosRuleFromPccRule: empty PCC rule ID, skipping")
		return nil
	}

	qosRuleID := GetQosRuleIdFromPccRuleId(pccRuleId)
	if qosRuleID == 0 {
		logger.QosLog.Warnw("BuildDeleteQosRuleFromPccRule: invalid PCC rule ID (cannot derive QoS Rule Identifier), skipping", "pcc_rule", pccRuleId)
		return nil
	}
	// A delete carries only the rule operation. The DQR bit stays 0: set, it marks the rule as the
	// default QoS rule, and deleting the default rule is a semantic error to the UE (cause #83).
	qRule := QosRule{
		Identifier:    qosRuleID,
		OperationCode: OperationCodeDeleteExistingQoSRule,
		QFI:           DefaultQFI,
	}

	return &qRule
}

func btou(b bool) uint8 {
	if b {
		return 1
	}
	return 0
}

func GetQosRuleIdFromPccRuleId(pccRuleId string) uint8 {
	if id, err := strconv.Atoi(pccRuleId); err != nil {
		// TODO: Error Log
		return 0
	} else {
		return uint8(id)
	}
}

// BuildPacketFilterListFromPccRule builds the rule's packet filters as a UE accepts them.
//
// A media flow arrives as two flow descriptions that are the reverse of each other, one per
// direction. Sent as two filters they carry identical components, which a UE rejects with 5GSM
// cause #44 (semantic errors in packet filters), so a flow and its reverse become one
// bidirectional filter. Each filter also gets its own identifier: the PCF does not number them,
// and filters that all carry identifier 0 are rejected with cause #45.
func (q *QosRule) BuildPacketFilterListFromPccRule(pccRule *models.PccRule) {
	pfList := []PacketFilter{}
	seen := map[string]int{}

	for _, flow := range pccRule.FlowInfos {
		key := reverseInsensitiveFlowKey(flow.GetFlowDescription())
		if i, ok := seen[key]; ok {
			pfList[i].Direction = PacketFilterDirectionBidirectional
			continue
		}
		pf := GetPacketFilterFromFlowInfo(&flow)
		pf.Identifier = uint8(len(pfList)%int(PacketFilterIdBitmask)) + 1
		seen[key] = len(pfList)
		pfList = append(pfList, pf)
	}
	q.PacketFilterList = pfList
}

// reverseInsensitiveFlowKey names a flow description so that the flow and its reverse share the
// name.
func reverseInsensitiveFlowKey(flowDesc string) string {
	if len(strings.Fields(flowDesc)) < 7 {
		return flowDesc
	}
	ipf := DecodeFlowDescToIPFilters(flowDesc)
	a := ipf.sAddrv4.addr + ":" + ipf.sPort
	b := ipf.dAddrv4.addr + ":" + ipf.dPort
	if a > b {
		a, b = b, a
	}
	return ipf.protoId + "|" + a + "|" + b
}

func GetPacketFilterFromFlowInfo(flowInfo *models.FlowInformation) PacketFilter {
	pf := &PacketFilter{
		Identifier: GetPfId(flowInfo.GetPackFiltId()),
		Direction:  GetPfDirectionFromPccFlowInfo(flowInfo.GetFlowDirection()),
	}

	// Fill PF component contents
	pf.GetPfContent(flowInfo.GetFlowDescription())

	return *pf
}

func GetPfId(pfID string) uint8 {
	if pfID == "" {
		logger.QosLog.Warnw("PackFiltId is empty, defaulting to 0")
		return 0
	}

	id, err := strconv.Atoi(pfID)
	if err != nil {
		logger.QosLog.Errorw("Error converting PackFiltId to int. Defaulting to 0", "pack_filt_id", pfID, "error", err)
		return 0
	}

	return uint8(id) & PacketFilterIdBitmask
}

// Get Packet Filter Directions
func GetPfDirectionFromPccFlowInfo(flowDir models.FlowDirectionRm) uint8 {
	switch flowDir {
	case models.FLOWDIRECTIONRM_UPLINK:
		return PacketFilterDirectionUplink
	case models.FLOWDIRECTIONRM_DOWNLINK:
		return PacketFilterDirectionDownlink
	case models.FLOWDIRECTIONRM_BIDIRECTIONAL:
		return PacketFilterDirectionBidirectional
	default:
		// TODO: Error Log
		return PacketFilterDirectionBidirectional
	}
}

// e.x. permit out ip-proto from x.x.x.x/maskbits port/port-range to assigned(x.x.x.x/maskbits) port/port-range
//
//	0		1 	2		3	  4   				5   		   6 	7						8
//
// See spec 29212-5.4.2 / 29512-5.6.3.2
func DecodeFlowDescToIPFilters(flowDesc string) *IPFilterRule {
	// Tokenize flow desc and make PF components
	pfcTags := strings.Fields(flowDesc)

	// get PF tags into IP filter components
	ipfRule := &IPFilterRule{}

	// Protocol Id/Next Header
	ipfRule.protoId = pfcTags[2]

	// decode source IP/mask
	ipfRule.decodeIpFilterAddrv4(true, pfcTags[4])

	// decode source port/port-range (optional)
	if pfcTags[6] == "to" {
		// decode source port/port-range
		ipfRule.decodeIpFilterPortInfo(true, pfcTags[5])

		// decode destination IP/mask
		ipfRule.decodeIpFilterAddrv4(false, pfcTags[7])

		// decode destination port/port-range(optional), if any
		if len(pfcTags) == 9 {
			ipfRule.decodeIpFilterPortInfo(false, pfcTags[8])
		}
	} else {
		// decode destination IP/mask
		ipfRule.decodeIpFilterAddrv4(false, pfcTags[6])

		// decode destination port/port-range(optional), if any
		if len(pfcTags) == 8 {
			ipfRule.decodeIpFilterPortInfo(false, pfcTags[7])
		}
	}

	return ipfRule
}

func (ipf *IPFilterRule) IsMatchAllIPFilter() bool {
	if ipf.sAddrv4.addr == "any" && ipf.dAddrv4.addr == "assigned" {
		return true
	}
	return false
}

func (ipfRule *IPFilterRule) decodeIpFilterPortInfo(source bool, tag string) {
	// check if it is single port or range
	ports := strings.Split(tag, "-")

	if len(ports) > 1 { // port range
		if source {
			ipfRule.sPortRange.lowLimit = ports[0]
			ipfRule.sPortRange.highLimit = ports[1]
		} else {
			ipfRule.dPortRange.lowLimit = ports[0]
			ipfRule.dPortRange.highLimit = ports[1]
		}
	} else {
		if source {
			ipfRule.sPort = ports[0]
		} else {
			ipfRule.dPort = ports[0]
		}
	}
}

func (ipfRule *IPFilterRule) decodeIpFilterAddrv4(source bool, tag string) {
	ipAndMask := strings.Split(tag, "/")
	if source {
		ipfRule.sAddrv4.addr = ipAndMask[0] // can be x.x.x.x or "any"
	} else {
		ipfRule.dAddrv4.addr = ipAndMask[0] // can be x.x.x.x or "assigned"
	}

	// mask can be nil
	if len(ipAndMask) > 1 {
		if source {
			ipfRule.sAddrv4.mask = ipAndMask[1]
		} else {
			ipfRule.dAddrv4.mask = ipAndMask[1]
		}
	}
}

func (pf *PacketFilter) GetPfContent(flowDesc string) {
	pfcList := []PacketFilterComponent{}

	ipf := DecodeFlowDescToIPFilters(flowDesc)

	// Make Packet Filter Component from decoded IPFilters

	// MatchAll Packet Filter
	if ipf.IsMatchAllIPFilter() {
		pfc := &PacketFilterComponent{
			ComponentType: PFComponentTypeMatchAll,
		}

		pfcList = append(pfcList, *pfc)
		pf.ContentLength += 1
		pf.Content = pfcList
		return
	}

	// The flow description is written from the network side, source then destination, and the
	// components below take the source as remote and the destination as local. That holds for a
	// downlink flow only: in an uplink flow the UE is the source, so the sides are swapped to keep
	// local on the UE.
	if pf.Direction == PacketFilterDirectionUplink {
		ipf.sAddrv4, ipf.dAddrv4 = ipf.dAddrv4, ipf.sAddrv4
		ipf.sPort, ipf.dPort = ipf.dPort, ipf.sPort
		ipf.sPortRange, ipf.dPortRange = ipf.dPortRange, ipf.sPortRange
	}

	// Protocol identifier/Next header type
	if pfc, plen := BuildPFCompProtocolId(ipf.protoId); pfc != nil {
		pfcList = append(pfcList, *pfc)
		pf.ContentLength += plen
	}

	// Remote Addr
	if pfc, plen := buildPFCompAddr(false, ipf.sAddrv4); pfc != nil {
		pfcList = append(pfcList, *pfc)
		pf.ContentLength += plen
	}

	// Remote Port
	if pfc, plen := buildPFCompPort(false, ipf.sPort); pfc != nil {
		pfcList = append(pfcList, *pfc)
		pf.ContentLength += plen
	}

	// Remote Port range
	if pfc, plen := buildPFCompPortRange(false, ipf.sPortRange); pfc != nil {
		pfcList = append(pfcList, *pfc)
		pf.ContentLength += plen
	}

	// Local Addr is left out. The local side of a UE's filter is the UE's own address, and UEs
	// reject a filter that states it with 5GSM cause #44; the local port, the remote address and
	// port and the protocol identify the flow.

	// Local Port
	if pfc, plen := buildPFCompPort(true, ipf.dPort); pfc != nil {
		pfcList = append(pfcList, *pfc)
		pf.ContentLength += plen
	}

	// Local Port range
	if pfc, plen := buildPFCompPortRange(true, ipf.dPortRange); pfc != nil {
		pfcList = append(pfcList, *pfc)
		pf.ContentLength += plen
	}

	pf.Content = pfcList
}

func buildPFCompAddr(local bool, val IPFilterRuleIpAddrV4) (*PacketFilterComponent, uint8) {
	component := PFComponentTypeIPv4RemoteAddress

	if local {
		component = PFComponentTypeIPv4LocalAddress
		// if local address value- "assigned" then don't need to set it
		if val.addr == "assigned" {
			return nil, 0
		}
	} else {
		// if remote address value- "any" then don't need to set it
		if val.addr == "any" {
			return nil, 0
		}
	}

	pfc := &PacketFilterComponent{
		ComponentType:  component,
		ComponentValue: make([]byte, 0),
	}

	var addr, mask []byte

	if ipAddr := net.ParseIP(val.addr); ipAddr == nil {
		return nil, 0
	} else {
		// check if it is valid v4 addr
		if v4addr := ipAddr.To4(); v4addr == nil {
			return nil, 0
		} else {
			addr = []byte(v4addr)
			pfc.ComponentValue = append(pfc.ComponentValue, addr...)
		}
	}

	if val.mask != "" {
		maskInt, err := strconv.Atoi(val.mask)
		if err != nil {
			logger.QosLog.Errorw("Error converting mask to int", "error", err)
		}
		mask = net.CIDRMask(maskInt, 32)
		pfc.ComponentValue = append(pfc.ComponentValue, mask...)
	} else {
		mask = net.CIDRMask(32, 32)
		pfc.ComponentValue = append(pfc.ComponentValue, mask...)
	}

	return pfc, 9
}

func buildPFCompPort(local bool, val string) (*PacketFilterComponent, uint8) {
	if val == "" {
		return nil, 0
	}

	component := PFComponentTypeSingleRemotePort
	if local {
		component = PFComponentTypeSingleLocalPort
	}

	pfc := &PacketFilterComponent{
		ComponentType:  component,
		ComponentValue: make([]byte, 2),
	}

	if port, err := strconv.Atoi(val); err == nil {
		port16 := uint16(port)
		pfc.ComponentValue = []byte{byte(port16 >> 8), byte(port16 & 0xff)}
	}
	return pfc, 3
}

func buildPFCompPortRange(local bool, val IPFilterRulePortRange) (*PacketFilterComponent, uint8) {
	if val.lowLimit == "" || val.highLimit == "" {
		return nil, 0
	}

	component := PFComponentTypeRemotePortRange
	if local {
		component = PFComponentTypeLocalPortRange
	}

	pfc := &PacketFilterComponent{
		ComponentType:  component,
		ComponentValue: make([]byte, 4),
	}

	// low port value
	if port, err := strconv.Atoi(val.lowLimit); err == nil {
		port16 := uint16(port)
		pfc.ComponentValue = []byte{byte(port16 >> 8), byte(port16 & 0xff)}
	}

	// high port value
	if port, err := strconv.Atoi(val.highLimit); err == nil {
		port16 := uint16(port)
		pfc.ComponentValue = append(pfc.ComponentValue, byte(port16>>8), byte(port16&0xff))
	}
	return pfc, 5
}

func BuildPFCompProtocolId(val string) (*PacketFilterComponent, uint8) {
	if val == "ip" {
		return nil, 0
	}

	pfc := &PacketFilterComponent{
		ComponentType:  PFComponentTypeProtocolIdentifierOrNextHeader,
		ComponentValue: make([]byte, 1),
	}

	if pfcVal, err := strconv.Atoi(val); err == nil {
		bs := make([]byte, 4)
		binary.BigEndian.PutUint32(bs, uint32(pfcVal))
		pfc.ComponentValue = []byte{bs[3]}
	} else {
		return nil, 0
	}

	return pfc, 2
}

func (pf *PacketFilter) MarshalBinary() (data []byte, err error) {
	packetFilterBuffer := bytes.NewBuffer(nil)
	header := 0 | pf.Direction<<4 | pf.Identifier
	// write header
	err = packetFilterBuffer.WriteByte(header)
	if err != nil {
		return nil, err
	}
	// write length of packet filter
	err = packetFilterBuffer.WriteByte(pf.ContentLength) // uint8(len(pf.Content)))
	if err != nil {
		return nil, err
	}

	for _, content := range pf.Content {
		err = packetFilterBuffer.WriteByte(content.ComponentType)
		if err != nil {
			return nil, err
		}
		_, err = packetFilterBuffer.Write(content.ComponentValue)
		if err != nil {
			return nil, err
		}
	}
	/*
		err = packetFilterBuffer.WriteByte(pf.Content)
		if err != nil {
			return nil, err
		}

		if pf.ComponentType == PacketFilterComponentTypeMatchAll || pf.Component == nil {
			_, err = packetFilterBuffer.Write(pf.Component)
			if err != nil {
				return nil, err
			}
		}
	*/
	return packetFilterBuffer.Bytes(), nil
}

func (r *QosRule) MarshalBinary() ([]byte, error) {
	ruleContentBuffer := bytes.NewBuffer(nil)

	// write rule content Header
	ruleContentHeader := r.OperationCode<<5 | r.DQR<<4 | uint8(len(r.PacketFilterList))
	ruleContentBuffer.WriteByte(ruleContentHeader)

	packetFilterListBuffer := &bytes.Buffer{}
	for _, pf := range r.PacketFilterList {
		var packetFilterBytes []byte
		if retPacketFilterByte, err := pf.MarshalBinary(); err != nil {
			return nil, err
		} else {
			packetFilterBytes = retPacketFilterByte
		}

		if _, err := packetFilterListBuffer.Write(packetFilterBytes); err != nil {
			return nil, err
		}
	}

	// write QoS
	if _, err := ruleContentBuffer.ReadFrom(packetFilterListBuffer); err != nil {
		return nil, err
	}
	if r.OperationCode != OperationCodeDeleteExistingQoSRule {
		// Only for Create/Modify
		if err := ruleContentBuffer.WriteByte(r.Precedence); err != nil {
			return nil, err
		}
		segregationAndQFIByte := r.Segregation<<6 | r.QFI
		if err := ruleContentBuffer.WriteByte(segregationAndQFIByte); err != nil {
			return nil, err
		}
	}

	ruleBuffer := bytes.NewBuffer(nil)
	// write QoS rule identifier
	if err := ruleBuffer.WriteByte(r.Identifier); err != nil {
		return nil, err
	}

	// write QoS rule length
	if err := binary.Write(ruleBuffer, binary.BigEndian, uint16(ruleContentBuffer.Len())); err != nil {
		return nil, err
	}

	// write QoS rule Content
	if _, err := ruleBuffer.ReadFrom(ruleContentBuffer); err != nil {
		return nil, err
	}

	return ruleBuffer.Bytes(), nil
}

type QoSRules []QosRule

func (rs QoSRules) MarshalBinary() (data []byte, err error) {
	qosRulesBuffer := bytes.NewBuffer(nil)

	for _, rule := range rs {
		var ruleBytes []byte
		if retRuleBytes, err := rule.MarshalBinary(); err != nil {
			return nil, err
		} else {
			ruleBytes = retRuleBytes
		}

		if _, err := qosRulesBuffer.Write(ruleBytes); err != nil {
			return nil, err
		}
	}
	return qosRulesBuffer.Bytes(), nil
}
