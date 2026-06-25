package stockbit

import "time"

type Trade struct {
	ExchangeTS time.Time `json:"exchange_ts"`
	ReceivedTS time.Time `json:"received_ts"`
	StockCode string `json:"stock_code"`
	Price int64 `json:"price"`
	Lot int64 `json:"lot"`
	Value int64 `json:"value"`
	Action string `json:"action"`
	Market string `json:"market"`
	Raw any `json:"raw,omitempty"`
}

type OrderbookLevel struct {
	Price int64 `json:"price"`
	Queue int64 `json:"queue"`
	Volume int64 `json:"volume"`
	Lot int64 `json:"lot"`
}

type OrderbookUpdate struct {
	StockCode string `json:"stock_code"`
	Side string `json:"side"`
	Levels []OrderbookLevel `json:"levels"`
	ExchangeTS string `json:"exchange_ts,omitempty"`
	ReceivedTS time.Time `json:"received_ts"`
	Raw string `json:"raw,omitempty"`
}
