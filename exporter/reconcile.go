package exporter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"spanfoundry/assemble"
	"spanfoundry/intake"
	"spanfoundry/store"
)

const MaxAuditPages = 128

type ReconcileRequest struct {
	Target string
	After  string
	Limit  int
}

type DeliveryState string

const (
	Delivered   DeliveryState = "confirmed"
	Unavailable DeliveryState = "unavailable"
	Missing     DeliveryState = "missing"
	Different   DeliveryState = "different"
)

type ReconcileItem struct {
	PageID         string        `json:"pageId"`
	ViewGeneration uint64        `json:"viewGeneration"`
	LocalReceipt   string        `json:"localReceipt"`
	RemoteReceipt  string        `json:"remoteReceipt,omitempty"`
	State          DeliveryState `json:"state"`
}

type Reconciliation struct {
	Target string          `json:"target"`
	Items  []ReconcileItem `json:"items"`
	Next   string          `json:"next,omitempty"`
}

func (s *Sender) Reconcile(ctx context.Context, request ReconcileRequest) (Reconciliation, error) {
	if !assemble.ValidLabel(request.Target) || request.Limit < 1 || request.Limit > MaxAuditPages ||
		(request.After != "" && !validPageID(request.After)) {
		return Reconciliation{}, ErrInvalid
	}
	target, ok := s.targets[request.Target]
	if !ok {
		return Reconciliation{}, ErrTarget
	}
	deliveries, err := s.archive.Deliveries(request.Target)
	if err != nil {
		return Reconciliation{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	start, err := afterDelivery(deliveries, request.After)
	if err != nil {
		return Reconciliation{}, err
	}
	report := Reconciliation{Target: request.Target, Items: make([]ReconcileItem, 0, request.Limit)}
	end := min(start+request.Limit, len(deliveries))
	for _, page := range deliveries[start:end] {
		if err := ctx.Err(); err != nil {
			return Reconciliation{}, err
		}
		item := s.compareReceipt(ctx, target, page)
		report.Items = append(report.Items, item)
	}
	if end < len(deliveries) {
		report.Next = deliveries[end-1].PageID
	}
	return report, nil
}

func afterDelivery(deliveries []store.Delivery, id string) (int, error) {
	if id == "" {
		return 0, nil
	}
	for i, page := range deliveries {
		if page.PageID == id {
			return i + 1, nil
		}
	}
	return 0, store.ErrNotFound
}

func (s *Sender) compareReceipt(ctx context.Context, target string, page store.Delivery) ReconcileItem {
	item := ReconcileItem{
		PageID: page.PageID, ViewGeneration: page.Generation, LocalReceipt: page.Receipt,
		State: Unavailable,
	}
	endpoint, err := url.Parse(target)
	if err != nil {
		return item
	}
	endpoint.Path = strings.TrimSuffix(endpoint.Path, "/") + "/" + page.PageID
	if endpoint.RawPath != "" {
		endpoint.RawPath = strings.TrimSuffix(endpoint.RawPath, "/") + "/" + page.PageID
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return item
	}
	req.Header.Set("Accept", "application/json")
	response, err := s.client.Do(req)
	if err != nil {
		return item
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusNotFound:
		item.State = Missing
		return item
	case http.StatusOK:
	default:
		return item
	}
	var remote Received
	if err := intake.DecodeJSON(http.MaxBytesReader(nil, response.Body, MaxPayloadBytes+4096), &remote); err != nil {
		return item
	}
	item.RemoteReceipt = remote.Ack.Receipt
	if err := checkReceipt(page, remote); err != nil {
		item.State = Different
		return item
	}
	item.State = Delivered
	return item
}

func checkReceipt(local store.Delivery, remote Received) error {
	if remote.Page.ID != local.PageID || remote.Ack.PageID != local.PageID ||
		remote.Ack.Receipt != local.Receipt || remote.Page.Generation != local.Generation ||
		remote.Page.Target != local.Target {
		return errors.New("remote identifies a different delivery")
	}
	if err := remote.Page.Validate(); err != nil {
		return fmt.Errorf("invalid remote payload: %w", err)
	}
	return nil
}
