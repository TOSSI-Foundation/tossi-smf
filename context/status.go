// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context

// StatusNumbers gives the SMF's numbers for its status line: the PDU sessions it holds, and its UPFs with how many of
// them have a PFCP association.
func StatusNumbers() []any {
	sessions := 0
	smContextPool.Range(func(_, _ any) bool {
		sessions++
		return true
	})
	upfs, associated := 0, 0
	if upi := GetUserPlaneInformation(); upi != nil {
		for _, node := range upi.UPFs {
			if node == nil || node.UPF == nil {
				continue
			}
			upfs++
			node.UPF.UpfLock.RLock()
			if node.UPF.UPFStatus == AssociatedSetUpSuccess {
				associated++
			}
			node.UPF.UpfLock.RUnlock()
		}
	}
	return []any{"sessions", sessions, "upfs", upfs, "upfs_associated", associated}
}
