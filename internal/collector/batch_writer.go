package collector

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"stockbit-realtime-server/internal/stockbit"
	"github.com/jackc/pgx/v5/pgxpool"
)

type BatchWriter struct {
	db *pgxpool.Pool
	ch chan stockbit.Trade
	batchMax int
	flushDur time.Duration
}
func NewBatchWriter(db *pgxpool.Pool, batchMax int, flushDur time.Duration) *BatchWriter {
	if batchMax<=0 { batchMax=500 }
	if flushDur<=0 { flushDur=time.Second }
	return &BatchWriter{db:db,ch:make(chan stockbit.Trade,20000),batchMax:batchMax,flushDur:flushDur}
}
func (w *BatchWriter) Add(t stockbit.Trade) {
	select { case w.ch<-t: default: log.Println("[writer] buffer full, drop") }
}
func (w *BatchWriter) Run(ctx context.Context) {
	ticker:=time.NewTicker(w.flushDur); defer ticker.Stop()
	batch:=make([]stockbit.Trade,0,w.batchMax)
	flush:=func(){
		if len(batch)==0 {return}
		if err:=w.insertBatch(ctx,batch); err!=nil {log.Printf("[writer] insert error: %v",err)}
		batch=batch[:0]
	}
	for {
		select {
		case <-ctx.Done(): flush(); return
		case t:=<-w.ch:
			batch=append(batch,t); if len(batch)>=w.batchMax {flush()}
		case <-ticker.C: flush()
		}
	}
}
func (w *BatchWriter) insertBatch(ctx context.Context, batch []stockbit.Trade) error {
	tx, err:=w.db.Begin(ctx); if err!=nil {return err}
	defer tx.Rollback(ctx)
	for _, t:= range batch {
		raw,_:=json.Marshal(t.Raw)
		_,err:=tx.Exec(ctx,`INSERT INTO running_trades(exchange_ts,received_ts,stock_code,price,lot,value,action,market,raw) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			t.ExchangeTS,t.ReceivedTS,t.StockCode,t.Price,t.Lot,t.Value,t.Action,t.Market,raw)
		if err!=nil {return err}
	}
	return tx.Commit(ctx)
}
