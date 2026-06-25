package stockbit

import (
	"strconv"
	"strings"
	"time"
)

func DecodeFrame(frame []byte) ([]Trade, []OrderbookUpdate) {
	var trades []Trade
	var obs []OrderbookUpdate
	for _, f := range parseFields(frame) {
		if f.WT != 2 {
			continue
		}
		switch f.Num {
		case 8:
			trades = append(trades, decodeField8(f.Data)...)
		case 10:
			if ob, ok := decodeField10(f.Data); ok {
				obs = append(obs, ob)
			}
		}
	}
	return trades, obs
}

func decodeField8(payload []byte) []Trade {
	var out []Trade
	for _, f := range parseFields(payload) {
		if f.Num == 1 && f.WT == 2 {
			if t, ok := decodeTradeItem(f.Data); ok {
				out = append(out, t)
			}
		}
	}
	return out
}

func decodeTradeItem(data []byte) (Trade, bool) {
	var stock string
	var sec, nano, action, market uint64
	var price, lot float64

	for _, f := range parseFields(data) {
		if f.WT == 2 {
			switch f.Num {
			case 1:
				for _, tf := range parseFields(f.Data) {
					if tf.Num == 1 {
						sec = tf.Val
					}
					if tf.Num == 2 {
						nano = tf.Val
					}
				}
			case 2:
				stock = string(f.Data)
			}
		}
		if f.WT == 1 {
			switch f.Num {
			case 3:
				price = readFloat64LE(f.Data)
			case 4:
				lot = readFloat64LE(f.Data) / 100.0
			}
		}
		if f.WT == 0 {
			switch f.Num {
			case 5:
				action = f.Val
			case 6:
				market = f.Val
			}
		}
	}
	if stock == "" || price <= 0 || lot <= 0 {
		return Trade{}, false
	}
	if len(stock) != 4 {
		return Trade{}, false
	}

	act := "UNKNOWN"
	if action == 1 {
		act = "BUY"
	} else if action == 2 {
		act = "SELL"
	}
	if act == "UNKNOWN" {
		return Trade{}, false
	}

	mkt := map[uint64]string{1: "RG", 2: "TN", 3: "NG", 4: "TT"}[market]
	if mkt == "" {
		mkt = "?"
	}

	lotInt := int64(lot + 0.5)
	priceInt := int64(price + 0.5)
	return Trade{
		ExchangeTS: time.Unix(int64(sec), int64(nano)),
		ReceivedTS: time.Now(),
		StockCode:  stock,
		Price:      priceInt,
		Lot:        lotInt,
		Value:      priceInt * lotInt * 100,
		Action:     act,
		Market:     mkt,
	}, true
}

func decodeField10(payload []byte) (OrderbookUpdate, bool) {
	var symbol, textPayload, ts string
	for _, f := range parseFields(payload) {
		if f.WT != 2 {
			continue
		}
		switch f.Num {
		case 1:
			symbol = string(f.Data)
		case 2:
			textPayload = string(f.Data)
		case 9:
			ts = string(f.Data)
		}
	}
	if !strings.HasPrefix(textPayload, "#O|") {
		return OrderbookUpdate{}, false
	}
	ob, ok := parseOrderbookText(textPayload)
	if !ok {
		return OrderbookUpdate{}, false
	}
	if ob.StockCode == "" {
		ob.StockCode = symbol
	}
	ob.ExchangeTS = ts
	ob.ReceivedTS = time.Now()
	ob.Raw = textPayload
	return ob, true
}

func parseOrderbookText(s string) (OrderbookUpdate, bool) {
	parts := strings.Split(s, "|")
	if len(parts) < 4 || parts[0] != "#O" {
		return OrderbookUpdate{}, false
	}
	ob := OrderbookUpdate{StockCode: parts[1], Side: strings.ToUpper(parts[2]), Levels: []OrderbookLevel{}}
	for _, p := range parts[3:] {
		if !strings.Contains(p, ";") {
			continue
		}
		x := strings.Split(p, ";")
		if len(x) < 3 {
			continue
		}
		price, e1 := strconv.ParseInt(x[0], 10, 64)
		queue, e2 := strconv.ParseInt(x[1], 10, 64)
		volume, e3 := strconv.ParseInt(x[2], 10, 64)
		if e1 != nil || e2 != nil || e3 != nil {
			continue
		}
		ob.Levels = append(ob.Levels, OrderbookLevel{Price: price, Queue: queue, Volume: volume, Lot: volume / 100})
	}
	return ob, ob.StockCode != "" && ob.Side != "" && len(ob.Levels) > 0
}
