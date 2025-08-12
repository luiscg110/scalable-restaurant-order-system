package domain

import "time"

type Item struct {
	ItemID   string
	Quantity int
	Value    float64
}

type Order struct {
	OrderID      string
	RestaurantID string
	OrderValue   float64
	Items        []Item
	CreatedAt    time.Time
}

// Simple invariants
func (o *Order) Validate() bool {
	if o.OrderID == "" || o.RestaurantID == "" || o.CreatedAt.IsZero() {
		return false
	}
	if o.OrderValue < 0 { return false }
	for _, it := range o.Items {
		if it.ItemID == "" || it.Quantity <= 0 || it.Value < 0 {
			return false
		}
	}
	return true
}

// Domain calculations (what needs to be materialized)
type DailyAgg struct {
	RestaurantID string
	Day          time.Time
	TotalOrders  int
	Revenue      float64
}

type ItemDailyAgg struct {
	ItemID       string
	Day          time.Time
	QuantitySold int
	Revenue      float64
}

func (o *Order) DayUTC() time.Time {
	utc := o.CreatedAt.UTC()
	y, m, d := utc.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

func (o *Order) ToDailyAgg() DailyAgg {
	return DailyAgg{
		RestaurantID: o.RestaurantID,
		Day:          o.DayUTC(),
		TotalOrders:  1,
		Revenue:      o.OrderValue,
	}
}

func (o *Order) ToItemDailyAggs() []ItemDailyAgg {
	day := o.DayUTC()
	out := make([]ItemDailyAgg, 0, len(o.Items))
	for _, it := range o.Items {
		if it.Quantity <= 0 { continue }
		out = append(out, ItemDailyAgg{
			ItemID:       it.ItemID,
			Day:          day,
			QuantitySold: it.Quantity,
			Revenue:      float64(it.Quantity) * it.Value,
		})
	}
	return out
}
