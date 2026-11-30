package store

import (
	"fmt"
	"slices"
)

type deliveryAudit struct {
	pages       map[deliveryKey]Delivery
	checkpoints map[string]string
	order       map[string][]Delivery
	watermarks  map[string]Watermark
}

func newDeliveryAudit() deliveryAudit {
	return deliveryAudit{
		pages:       make(map[deliveryKey]Delivery),
		checkpoints: make(map[string]string),
		order:       make(map[string][]Delivery),
		watermarks:  make(map[string]Watermark),
	}
}

func (d *deliveryAudit) observe(page Delivery) error {
	key := deliveryKey{target: page.Target, pageID: page.PageID}
	if _, exists := d.pages[key]; exists {
		return fmt.Errorf("duplicate delivery in audit for %s at page %s", page.Target, page.PageID)
	}
	d.pages[key] = page
	d.checkpoints[page.Target] = page.PageID
	d.order[page.Target] = append(d.order[page.Target], cloneDelivery(page))
	return nil
}

// ordered returns a target's confirmed pages in commit order.
func (d *deliveryAudit) ordered(target string) []Delivery {
	return d.order[target]
}

// checkpoint returns the latest confirmed page for a target.
func (d *deliveryAudit) checkpoint(target string) (Delivery, bool) {
	id, ok := d.checkpoints[target]
	if !ok {
		return Delivery{}, false
	}
	for _, page := range d.order[target] {
		if page.PageID == id {
			return page, true
		}
	}
	return Delivery{}, false
}

func (d *deliveryAudit) targets() []string {
	targets := make([]string, 0, len(d.order))
	for target := range d.order {
		targets = append(targets, target)
	}
	slices.Sort(targets)
	return targets
}

func (d *deliveryAudit) check(state state, latest bool) error {
	for key, confirmed := range d.pages {
		index, ok := state.deliveryKeys[key]
		if !ok || index >= len(state.deliveries) || !sameDelivery(state.deliveries[index], confirmed) {
			return fmt.Errorf("receipt index differs from page %s for %s", key.pageID, key.target)
		}
	}
	if !latest {
		return nil
	}
	if len(state.deliveryKeys) != len(d.pages) || len(state.checkpoints) != len(d.checkpoints) {
		return fmt.Errorf("delivery index counts differ from archive")
	}
	for target, pageID := range d.checkpoints {
		point, ok := state.checkpoints[target]
		if !ok || point.PageID != pageID {
			return fmt.Errorf("checkpoint differs from latest receipt for %s", target)
		}
	}
	if len(state.watermarks) != len(d.watermarks) {
		return fmt.Errorf("watermark index counts differ from archive")
	}
	for target, observed := range d.watermarks {
		installed, ok := state.watermarks[target]
		if !ok || !sameWatermark(installed, observed) {
			return fmt.Errorf("watermark index differs for %s", target)
		}
	}
	return nil
}

// observeWatermark folds a switch or an advance into the audit's view of a
// target's installed positions, verifying it against the pages observed so far.
func (d *deliveryAudit) observeWatermark(record Record, archive *Archive) error {
	watermark := record.Watermark.Clone()
	if current, ok := d.watermarks[watermark.Target]; ok {
		if record.Delivery == nil {
			return fmt.Errorf("watermark advance for %s carries no page", watermark.Target)
		}
		if err := archive.advanceContinuity(current, *record.Delivery); err != nil {
			return fmt.Errorf("watermark advance for %s: %w", watermark.Target, err)
		}
		// The page itself is folded in separately; recompute the positions the
		// advance contributes from the current watermark and the page traces.
		advanced, err := current.Advance(func(id string) (int, bool) {
			return archive.segmentAt(id, record.Delivery.Generation)
		}, *record.Delivery)
		if err != nil {
			return fmt.Errorf("watermark advance for %s: %w", watermark.Target, err)
		}
		if !sameWatermark(advanced, watermark) {
			return fmt.Errorf("watermark advance for %s differs from its page", watermark.Target)
		}
	} else {
		checkpoint, ok := d.checkpoint(watermark.Target)
		if !ok {
			return fmt.Errorf("watermark switch for %s has no v1 checkpoint", watermark.Target)
		}
		if _, err := archive.buildSwitch(watermark, d.ordered(watermark.Target), checkpoint,
			func(id string, limit uint64) (int, bool) {
				return archive.segmentAt(id, limit)
			}); err != nil {
			return fmt.Errorf("watermark switch for %s: %w", watermark.Target, err)
		}
	}
	d.watermarks[watermark.Target] = watermark
	return nil
}
