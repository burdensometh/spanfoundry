package store

import "fmt"

type deliveryAudit struct {
	pages      map[deliveryKey]Delivery
	watermarks map[string]string
}

func newDeliveryAudit() deliveryAudit {
	return deliveryAudit{
		pages: make(map[deliveryKey]Delivery), watermarks: make(map[string]string),
	}
}

func (d *deliveryAudit) observe(page Delivery) error {
	key := deliveryKey{target: page.Target, pageID: page.PageID}
	if _, exists := d.pages[key]; exists {
		return fmt.Errorf("duplicate delivery in audit for %s at page %s", page.Target, page.PageID)
	}
	d.pages[key] = page
	d.watermarks[page.Target] = page.PageID
	return nil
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
	if len(state.deliveryKeys) != len(d.pages) || len(state.checkpoints) != len(d.watermarks) {
		return fmt.Errorf("delivery index counts differ from archive")
	}
	for target, pageID := range d.watermarks {
		point, ok := state.checkpoints[target]
		if !ok || point.PageID != pageID {
			return fmt.Errorf("checkpoint differs from latest receipt for %s", target)
		}
	}
	return nil
}
