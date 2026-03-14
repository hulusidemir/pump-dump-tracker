package dashboard

import (
	"context"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"time"

	"github.com/spymeta/pump-dump-tracker/internal/config"
	"github.com/spymeta/pump-dump-tracker/internal/store"
)

// Server is the lightweight web dashboard.
type Server struct {
	cfg  *config.DashboardConfig
	repo *store.Repository
	tmpl *template.Template
	srv  *http.Server
}

// pageData holds all data passed to the HTML template.
type pageData struct {
	Stats      *store.TradeStats
	Signals    []signalRow
	Trades     []tradeRow
	GeneratedAt string
	WinRate    string
	TotalPnl   string
}

type signalRow struct {
	Symbol         string
	BybitZScore    string
	BinanceZScore  string
	BybitBuyRatio  string
	BinanceBuyRatio string
	BybitImbalance string
	BinanceImbalance string
	Time           string
}

type tradeRow struct {
	Symbol     string
	EntryPrice string
	Quantity   string
	Time       string
	Scenarios  []scenarioRow
}

type scenarioRow struct {
	TPLabel    string
	TPPrice    string
	SLPrice    string
	Status     string
	StatusCSS  string
	ClosePrice string
	PnlPct     string
	PnlCSS     string
}

// NewServer creates a new dashboard server.
func NewServer(cfg *config.DashboardConfig, repo *store.Repository) *Server {
	funcMap := template.FuncMap{}
	tmpl := template.Must(template.New("dashboard").Funcs(funcMap).Parse(dashboardHTML))
	return &Server{
		cfg:  cfg,
		repo: repo,
		tmpl: tmpl,
	}
}

// Start launches the HTTP server in its own goroutine. Non-blocking.
func (s *Server) Start(ctx context.Context) {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleIndex)

	s.srv = &http.Server{
		Addr:         s.cfg.ListenAddr,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		log.Printf("[DASHBOARD] listening on %s", s.cfg.ListenAddr)
		if err := s.srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("[DASHBOARD] server error: %v", err)
		}
	}()

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = s.srv.Shutdown(shutCtx)
		log.Println("[DASHBOARD] server stopped")
	}()
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}

	ctx := r.Context()

	stats, err := s.repo.GetStats(ctx)
	if err != nil {
		http.Error(w, "DB error: "+err.Error(), 500)
		return
	}

	rawSignals, err := s.repo.RecentSignals(ctx, 50)
	if err != nil {
		http.Error(w, "DB error: "+err.Error(), 500)
		return
	}

	rawTrades, err := s.repo.RecentTrades(ctx, 50)
	if err != nil {
		http.Error(w, "DB error: "+err.Error(), 500)
		return
	}

	// Transform signals
	signals := make([]signalRow, 0, len(rawSignals))
	for _, s := range rawSignals {
		signals = append(signals, signalRow{
			Symbol:           s.Symbol,
			BybitZScore:      fmt.Sprintf("%.2f", s.BybitZScore),
			BinanceZScore:    fmt.Sprintf("%.2f", s.BinanceZScore),
			BybitBuyRatio:    fmt.Sprintf("%.1f%%", s.BybitBuyRatio*100),
			BinanceBuyRatio:  fmt.Sprintf("%.1f%%", s.BinanceBuyRatio*100),
			BybitImbalance:   fmt.Sprintf("%.2fx", s.BybitImbalance),
			BinanceImbalance: fmt.Sprintf("%.2fx", s.BinanceImbalance),
			Time:             time.UnixMilli(s.DetectedAt).UTC().Format("2006-01-02 15:04:05"),
		})
	}

	// Transform trades
	trades := make([]tradeRow, 0, len(rawTrades))
	for _, t := range rawTrades {
		tr := tradeRow{
			Symbol:     t.Symbol,
			EntryPrice: fmt.Sprintf("%.8f", t.EntryPrice),
			Quantity:   fmt.Sprintf("%.6f", t.Quantity),
			Time:       time.UnixMilli(t.EnteredAt).UTC().Format("2006-01-02 15:04:05"),
		}
		for _, sc := range t.Scenarios {
			sr := scenarioRow{
				TPLabel: fmt.Sprintf("TP +%.0f%%", sc.TPPct),
				TPPrice: fmt.Sprintf("%.8f", sc.TPPrice),
				SLPrice: fmt.Sprintf("%.8f", sc.SLPrice),
				Status:  sc.Status,
			}
			switch sc.Status {
			case "Open":
				sr.StatusCSS = "status-open"
				sr.ClosePrice = "—"
				sr.PnlPct = "—"
				sr.PnlCSS = ""
			case "Closed_Success":
				sr.StatusCSS = "status-win"
				sr.ClosePrice = fmt.Sprintf("%.8f", sc.ClosePrice)
				sr.PnlPct = fmt.Sprintf("+%.2f%%", sc.PnlPct)
				sr.PnlCSS = "text-green-400"
			case "Closed_Failed":
				sr.StatusCSS = "status-loss"
				sr.ClosePrice = fmt.Sprintf("%.8f", sc.ClosePrice)
				sr.PnlPct = fmt.Sprintf("%.2f%%", sc.PnlPct)
				sr.PnlCSS = "text-red-400"
			}
			tr.Scenarios = append(tr.Scenarios, sr)
		}
		trades = append(trades, tr)
	}

	// Win rate
	winRate := "N/A"
	total := stats.ClosedSuccess + stats.ClosedFailed
	if total > 0 {
		winRate = fmt.Sprintf("%.1f%%", float64(stats.ClosedSuccess)/float64(total)*100)
	}

	totalPnl := "N/A"
	if stats.ClosedSuccess > 0 || stats.ClosedFailed > 0 {
		pnl := stats.AvgWinPnlPct*float64(stats.ClosedSuccess) + stats.AvgLossPnlPct*float64(stats.ClosedFailed)
		totalPnl = fmt.Sprintf("%.2f%%", pnl)
	}

	data := pageData{
		Stats:       stats,
		Signals:     signals,
		Trades:      trades,
		GeneratedAt: time.Now().UTC().Format("2006-01-02 15:04:05 UTC"),
		WinRate:     winRate,
		TotalPnl:    totalPnl,
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := s.tmpl.Execute(w, data); err != nil {
		log.Printf("[DASHBOARD] template error: %v", err)
	}
}

const dashboardHTML = `<!DOCTYPE html>
<html lang="en" class="dark">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>PDT // Pump & Dump Tracker</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'><path d='M8 14 L16 2 L24 14 Z' fill='%2300ff41'/><path d='M8 18 L16 30 L24 18 Z' fill='%23f87171'/></svg>">
<link href="https://cdn.jsdelivr.net/npm/tailwindcss@2.2.19/dist/tailwind.min.css" rel="stylesheet">
<style>
  :root { --bg: #0a0a0a; --surface: #111111; --border: #1e1e1e; --accent: #00ff41; --dim: #555; }
  body { background: var(--bg); color: #c0c0c0; font-family: 'Courier New', monospace; }
  .surface { background: var(--surface); border: 1px solid var(--border); }
  .accent { color: var(--accent); }
  .dim { color: var(--dim); }
  .glow { text-shadow: 0 0 8px rgba(0,255,65,0.4); }
  table { border-collapse: collapse; width: 100%; }
  th { text-transform: uppercase; font-size: 0.65rem; letter-spacing: 0.1em; color: #666; padding: 0.5rem 0.75rem; text-align: left; border-bottom: 1px solid var(--border); }
  td { padding: 0.5rem 0.75rem; border-bottom: 1px solid #141414; font-size: 0.8rem; white-space: nowrap; }
  tr:hover td { background: #161616; }
  .status-open { background: #332b00; color: #fbbf24; font-size: 0.7rem; padding: 2px 8px; border-radius: 2px; font-weight: bold; }
  .status-win { background: #0a2e12; color: #34d399; font-size: 0.7rem; padding: 2px 8px; border-radius: 2px; font-weight: bold; }
  .status-loss { background: #2e0a0a; color: #f87171; font-size: 0.7rem; padding: 2px 8px; border-radius: 2px; font-weight: bold; }
  .stat-card { border-left: 3px solid var(--accent); }
  .stat-card-warn { border-left: 3px solid #fbbf24; }
  .stat-card-red { border-left: 3px solid #f87171; }
  .stat-card-blue { border-left: 3px solid #60a5fa; }
  .num { font-variant-numeric: tabular-nums; }
  ::-webkit-scrollbar { width: 6px; height: 6px; }
  ::-webkit-scrollbar-track { background: var(--bg); }
  ::-webkit-scrollbar-thumb { background: #333; border-radius: 3px; }
  @keyframes blink { 0%, 100% { opacity: 1; } 50% { opacity: 0.3; } }
  .live-dot { width: 8px; height: 8px; background: var(--accent); border-radius: 50%; display: inline-block; animation: blink 1.5s ease-in-out infinite; }
</style>
</head>
<body class="min-h-screen p-4 md:p-8">

<!-- HEADER -->
<div class="flex items-center justify-between mb-8">
  <div>
    <h1 class="text-xl font-bold accent glow tracking-widest">PDT://PUMP-DUMP-TRACKER</h1>
    <p class="dim text-xs mt-1">Forward-Test Dashboard &mdash; Real-time Signal & Trade Monitor</p>
  </div>
  <div class="flex items-center gap-3">
    <span class="live-dot"></span>
    <span class="text-xs dim">LIVE &mdash; {{.GeneratedAt}}</span>
    <a href="/" class="ml-4 text-xs accent border border-green-900 px-3 py-1 hover:bg-green-900 hover:bg-opacity-30 transition">[REFRESH]</a>
  </div>
</div>

<!-- STATS GRID -->
<div class="grid grid-cols-2 md:grid-cols-4 lg:grid-cols-7 gap-3 mb-8">
  <div class="surface p-3 stat-card">
    <div class="text-xs dim mb-1">SIGNALS</div>
    <div class="text-2xl font-bold accent glow num">{{.Stats.TotalSignals}}</div>
  </div>
  <div class="surface p-3 stat-card">
    <div class="text-xs dim mb-1">TRADES</div>
    <div class="text-2xl font-bold accent glow num">{{.Stats.TotalTrades}}</div>
  </div>
  <div class="surface p-3 stat-card-warn">
    <div class="text-xs dim mb-1">OPEN</div>
    <div class="text-2xl font-bold text-yellow-400 num">{{.Stats.OpenScenarios}}</div>
  </div>
  <div class="surface p-3 stat-card">
    <div class="text-xs dim mb-1">WINS</div>
    <div class="text-2xl font-bold text-green-400 num">{{.Stats.ClosedSuccess}}</div>
  </div>
  <div class="surface p-3 stat-card-red">
    <div class="text-xs dim mb-1">LOSSES</div>
    <div class="text-2xl font-bold text-red-400 num">{{.Stats.ClosedFailed}}</div>
  </div>
  <div class="surface p-3 stat-card-blue">
    <div class="text-xs dim mb-1">WIN RATE</div>
    <div class="text-2xl font-bold text-blue-400 num">{{.WinRate}}</div>
  </div>
  <div class="surface p-3 stat-card-blue">
    <div class="text-xs dim mb-1">CUMUL. PnL</div>
    <div class="text-2xl font-bold text-blue-400 num">{{.TotalPnl}}</div>
  </div>
</div>

<!-- RECENT SIGNALS -->
<div class="surface mb-8">
  <div class="px-4 py-3 border-b" style="border-color: var(--border);">
    <h2 class="text-sm font-bold accent tracking-wider">&#x25B6; RECENT SIGNALS</h2>
  </div>
  <div class="overflow-x-auto">
    <table>
      <thead>
        <tr>
          <th>Symbol</th>
          <th>Bybit Z</th>
          <th>Binance Z</th>
          <th>Bybit Buy%</th>
          <th>Binance Buy%</th>
          <th>Bybit Imbal</th>
          <th>Binance Imbal</th>
          <th>Detected (UTC)</th>
        </tr>
      </thead>
      <tbody>
        {{if .Signals}}
        {{range .Signals}}
        <tr>
          <td class="font-bold text-white">{{.Symbol}}</td>
          <td class="accent num">{{.BybitZScore}}</td>
          <td class="accent num">{{.BinanceZScore}}</td>
          <td class="num">{{.BybitBuyRatio}}</td>
          <td class="num">{{.BinanceBuyRatio}}</td>
          <td class="num">{{.BybitImbalance}}</td>
          <td class="num">{{.BinanceImbalance}}</td>
          <td class="dim">{{.Time}}</td>
        </tr>
        {{end}}
        {{else}}
        <tr><td colspan="8" class="text-center dim py-6">No signals detected yet. Engine is scanning...</td></tr>
        {{end}}
      </tbody>
    </table>
  </div>
</div>

<!-- TRADE SCENARIOS -->
<div class="surface">
  <div class="px-4 py-3 border-b" style="border-color: var(--border);">
    <h2 class="text-sm font-bold accent tracking-wider">&#x25B6; TRADE SCENARIOS (Forward-Test)</h2>
  </div>
  <div class="overflow-x-auto">
    <table>
      <thead>
        <tr>
          <th>Symbol</th>
          <th>Entry Price</th>
          <th>Qty</th>
          <th>Entered (UTC)</th>
          <th>Scenario</th>
          <th>TP Target</th>
          <th>SL Target</th>
          <th>Status</th>
          <th>Close Price</th>
          <th>PnL</th>
        </tr>
      </thead>
      <tbody>
        {{if .Trades}}
        {{range .Trades}}
        {{$trade := .}}
        {{range $i, $sc := .Scenarios}}
        <tr>
          {{if eq $i 0}}
          <td class="font-bold text-white">{{$trade.Symbol}}</td>
          <td class="num">{{$trade.EntryPrice}}</td>
          <td class="num dim">{{$trade.Quantity}}</td>
          <td class="dim">{{$trade.Time}}</td>
          {{else}}
          <td></td><td></td><td></td><td></td>
          {{end}}
          <td class="font-bold">{{$sc.TPLabel}}</td>
          <td class="num text-green-700">{{$sc.TPPrice}}</td>
          <td class="num text-red-700">{{$sc.SLPrice}}</td>
          <td><span class="{{$sc.StatusCSS}}">{{$sc.Status}}</span></td>
          <td class="num">{{$sc.ClosePrice}}</td>
          <td class="num font-bold {{$sc.PnlCSS}}">{{$sc.PnlPct}}</td>
        </tr>
        {{end}}
        <tr><td colspan="10" style="height:2px; background: var(--border); padding:0;"></td></tr>
        {{end}}
        {{else}}
        <tr><td colspan="10" class="text-center dim py-6">No trades executed yet. Waiting for confirmed pump signals...</td></tr>
        {{end}}
      </tbody>
    </table>
  </div>
</div>

<!-- FOOTER -->
<div class="mt-6 text-center dim text-xs">
  PDT v1.0 &mdash; Forward-Testing Engine &mdash; Not Financial Advice &mdash; <a href="/" class="accent hover:underline">Refresh</a>
</div>

<footer class="mt-12 pt-6 border-t border-gray-800 text-center text-gray-600 text-xs font-mono tracking-widest">
  [ SYSTEM ARCHITECT: HULUSİ DEMİR ]
</footer>

</body>
</html>`
