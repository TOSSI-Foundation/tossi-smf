// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package consumer

import (
	"context"
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/Nnrf_NFDiscovery"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	smfContext "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
)

type amfSearch func(context.Context, string, Nnrf_NFDiscovery.ApiSearchNFInstancesRequest) (*models.SearchResult, error)

func stubAMFSearch(t *testing.T, caching bool, cached, direct amfSearch) (directCalls *int) {
	t.Helper()
	oldCached, oldDirect := searchServingAMFCached, searchServingAMFDirect
	oldCaching := smfContext.SMF_Self().EnableNrfCaching
	t.Cleanup(func() {
		searchServingAMFCached, searchServingAMFDirect = oldCached, oldDirect
		smfContext.SMF_Self().EnableNrfCaching = oldCaching
	})
	n := 0
	smfContext.SMF_Self().EnableNrfCaching = caching
	searchServingAMFCached = cached
	searchServingAMFDirect = func(ctx context.Context, uri string, opts Nnrf_NFDiscovery.ApiSearchNFInstancesRequest) (*models.SearchResult, error) {
		n++
		return direct(ctx, uri, opts)
	}
	return &n
}

func found(ids ...string) amfSearch {
	return func(context.Context, string, Nnrf_NFDiscovery.ApiSearchNFInstancesRequest) (*models.SearchResult, error) {
		res := &models.SearchResult{NfInstances: []models.NFProfileDiscovery{}}
		for _, id := range ids {
			res.NfInstances = append(res.NfInstances, amfDiscoveryProfile(id, "https://"+id+":29518"))
		}
		return res, nil
	}
}

func nilResult(context.Context, string, Nnrf_NFDiscovery.ApiSearchNFInstancesRequest) (*models.SearchResult, error) {
	return nil, nil
}

func servingAMFContext(id string) *smfContext.SMContext {
	return &smfContext.SMContext{ServingNfId: id, SubConsumerLog: logger.ConsumerLog}
}

// TB-001: after an AMF restart the NRF cache holds only the old AMF, so the
// lookup for the new one is empty. That used to panic on NfInstances[0].
func TestSendNFDiscoveryServingAMF(t *testing.T) {
	t.Run("cache hit", func(t *testing.T) {
		calls := stubAMFSearch(t, true, found("amf-1"), found("amf-1"))
		sm := servingAMFContext("amf-1")
		if _, err := SendNFDiscoveryServingAMF(sm); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if *calls != 0 {
			t.Errorf("NRF queried directly %d times on a cache hit", *calls)
		}
		if got := sm.AMFProfile.GetNfInstanceId(); got != "amf-1" {
			t.Errorf("AMF profile = %q, want amf-1", got)
		}
	})

	t.Run("stale cache falls back to NRF", func(t *testing.T) {
		calls := stubAMFSearch(t, true, found(), found("amf-2"))
		sm := servingAMFContext("amf-2")
		if _, err := SendNFDiscoveryServingAMF(sm); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if *calls != 1 {
			t.Errorf("NRF queried directly %d times, want 1", *calls)
		}
		if got := sm.AMFProfile.GetNfInstanceId(); got != "amf-2" {
			t.Errorf("AMF profile = %q, want amf-2", got)
		}
	})

	t.Run("AMF unknown to NRF returns an error", func(t *testing.T) {
		stubAMFSearch(t, true, found(), found())
		if _, err := SendNFDiscoveryServingAMF(servingAMFContext("amf-3")); err == nil {
			t.Fatal("expected an error when no AMF is found")
		}
	})

	t.Run("caching off and nil result returns an error", func(t *testing.T) {
		stubAMFSearch(t, false, found("unused"), nilResult)
		if _, err := SendNFDiscoveryServingAMF(servingAMFContext("amf-4")); err == nil {
			t.Fatal("expected an error for a nil search result")
		}
	})
}
