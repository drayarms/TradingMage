#!/usr/bin/env python3
"""Seven local endpoint cases; never imports app.py or reads credentials itself."""
import argparse,csv,datetime,json,os,re,shlex,subprocess,sys,uuid,zipfile
from pathlib import Path
from collections import Counter
from zoneinfo import ZoneInfo

CASES=[('ADBE','07-30','09-10','Early-September short; expected reentry'),('AMAT','08-01','08-20','Around August 12: expected fourth short attempt'),('AMD','10-01','10-16','Inspect short entry and exit near October 8, then expected reentry'),('CRM','11-09','11-22','Short around November 12–15; expected reentry'),('INTC','09-28','10-17','Early-October short; expected reentry near October 8'),('JPM','11-12','11-28','Short entry/exit after November 13; expected reentry'),('TSLA','09-20','10-03','Short around September 25; expected reentry')]
SCHEMA='turning-point-reentry-investigation-v1'

def base_arguments(path):
    text=Path(path).read_text().replace('\\\n',' ')
    tokens=shlex.split(text,comments=True)
    index=next((i for i,t in enumerate(tokens) if t in ('plot','run') and i>0 and Path(tokens[i-1]).name=='run_local_endpoint.sh'),None)
    if index is None:raise ValueError('Base must be a simple bash ./run_local_endpoint.sh plot/run command; shell logic is not executed.')
    values={}
    for token in tokens[index+1:]:
        if '=' not in token:raise ValueError('Unexpected base-command token: '+token)
        key,value=token.split('=',1)
        if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',key) or any(c in value for c in ('$','`',';','\n')):raise ValueError('Unsupported shell expansion in base command: '+key)
        values[key]=value
    if values.get('strategy_name')!='range_trend':raise ValueError('Expected strategy_name=range_trend')
    if values.get('range_turning_point_enabled','true').lower()!='true':raise ValueError('Enable range_turning_point_enabled in the base command')
    return values

def timestamp(year,day,hour):
    return datetime.datetime.fromisoformat(f'{year}-{day}T{hour:02}:00:00').replace(tzinfo=ZoneInfo('America/New_York')).isoformat()

def plan(args,base):
    result=[]
    for ticker,start,end,note in CASES:
        if args.case and ticker not in args.case:continue
        if ticker=='AMD' and args.amd_window=='august':start,end,note='08-01','08-16','Expected short reentry near August 8'
        values=dict(base,start=timestamp(args.year,start,4),end=timestamp(args.year,end,20),tickers=ticker)
        # Run returns JSON, avoiding chart generation overhead. The same
        # explicitly supplied trading/indicator options still reach BackTester.
        result.append(dict(ticker=ticker,start=values['start'],end=values['end'],note=note,arguments=[k+'='+v for k,v in values.items()]))
    return result

def write_csv(path,rows):
    if not rows:path.write_text('');return
    keys=list(dict.fromkeys(k for row in rows for k in row))
    with path.open('w',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=keys);writer.writeheader()
        for row in rows:writer.writerow({k:json.dumps(v,separators=(',',':')) if isinstance(v,(dict,list)) else v for k,v in row.items()})

def process_result(path,out,case):
    result=json.loads(path.read_text());diag=result.get('reentry_investigation')
    if not isinstance(diag,dict) or diag.get('schema')!=SCHEMA:raise ValueError('Missing diagnostic schema. Install the V38 app files and ensure the existing runner passes its environment to Uvicorn.')
    if result.get('tickers')!=[case['ticker']]:raise ValueError('Response ticker selection differs from the requested case')
    settings=result.get('strategy_settings',{})
    for token in case.get('arguments',[]):
        key,value=token.split('=',1)
        if key not in settings:continue
        actual=settings[key]
        expected=(value.lower()=='true') if isinstance(actual,bool) else float(value) if isinstance(actual,(int,float)) else value
        if actual!=expected:raise ValueError('Returned trading setting differs from the base command: '+key)
    (out/'diagnostics.json').write_text(json.dumps(diag,indent=2,allow_nan=False))
    flattened=[]
    for row in diag['records']:
        item={k:v for k,v in row.items() if k not in ('checks','values')}
        item.update(row['values']);item.update({'check_'+k:v for k,v in row['checks'].items()});flattened.append(item)
    write_csv(out/'decisions.csv',flattened)
    write_csv(out/'actual_prepare_calls.csv',diag['actual_prepare_entry_calls'])
    write_csv(out/'emergency_snapshots.csv',result.get('turning_point_emergency_snapshots',[]))
    write_csv(out/'emergency_triggers.csv',result.get('turning_point_emergency_exit_events',[]))
    orders=result.get('execution_order_events',[]);write_csv(out/'execution_orders.csv',orders)
    trades=[e for e in result.get('trade_events',[]) if str(e.get('strategy_direction','')).startswith('turning_point_range_') or e.get('strategy_type')=='turning_point_range']
    write_csv(out/'trades.csv',trades)
    for ticker,rows in diag.get('working_candles',{}).items():write_csv(out/(ticker+'_working_candles.csv'),rows)
    for ticker,rows in diag.get('lower_candles',{}).items():write_csv(out/(ticker+'_lower_candles.csv'),rows)
    for ticker,rows in diag.get('gradient_reference_candles',{}).items():write_csv(out/(ticker+'_gradient_reference_candles.csv'),list(rows.values()))
    (out/'universal_veto_witnesses.json').write_text(json.dumps(diag.get('universal_veto_witnesses',[]),indent=2))
    points=[dict(ticker=t,**r) for t,rows in diag.get('confirmed_turning_points',{}).items() for r in rows];write_csv(out/'turning_points.csv',points)
    lines=[f"## {case['ticker']}: {case['start']} through {case['end']}",case['note'],'','### Actual turning-point trades','', '| Time | Direction | Event | Price | Realized P&L | Trigger/exit reason |','|---|---|---|---:|---:|---|']
    for e in trades:lines.append('| '+' | '.join(str(e.get(k,'')) for k in ('time','strategy_direction','event_type','price','realized_delta'))+' | '+str(e.get('entry_trigger') or e.get('exit_reason') or '')+' |')
    if not trades:lines.append('| — | — | No TP fills in this flat-start window | | | |')
    lines+=['','### Short-side blockers after a completed exit','','Counts are decision observations; multiple checks can fail together.']
    for key,counts in diag.get('blocking_observation_counts',{}).items():
        if ':short:' not in key:continue
        lines+=['',key]+[f'- {reason}: {count}' for reason,count in sorted(counts.items(),key=lambda item:-item[1])]
    near=[r for r in diag.get('near_misses',[]) if r['side']=='short']
    lines+=['','### Short-side near misses / ready spans','','| First observation | Last observation | Pattern | Failed checks | Market range |','|---|---|---|---|---|']
    for r in near[:100]:lines.append(f"| {r['first_at']} | {r['last_at']} | {r['pattern']} | {', '.join(r['failed_checks']) or 'None: check orders/fills'} | {r.get('minimum_market_price')} – {r.get('maximum_market_price')} |")
    lines+=['','See decisions.csv for every compressed decision span, including disabled patterns and cycles with no original fill/exit. Actual prepare calls and order status files distinguish missing qualification from submitted-but-unfilled orders.','This custom run starts flat at its requested start. Indicator warmup does not reconstruct positions or retry opportunities from earlier runs. Extend start if an expected original entry is absent.','']
    text='\n'.join(lines);(out/'summary.md').write_text(text)
    return text

def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--base-command',default='run_range_cross_test.sh');ap.add_argument('--runner',default='run_local_endpoint.sh')
    ap.add_argument('--case',action='append',choices=[c[0] for c in CASES]);ap.add_argument('--year',type=int,default=2026)
    ap.add_argument('--amd-window',choices=('october','august'),default='october');ap.add_argument('--output-dir');ap.add_argument('--dry-run',action='store_true')
    args=ap.parse_args(argv);project=Path.cwd();base=base_arguments(project/args.base_command);cases=plan(args,base)
    if args.dry_run:
        print(json.dumps(dict(mode='plan_only',timezone='America/New_York',cases=cases),indent=2));return 0
    runner=(project/args.runner).resolve()
    if not runner.is_file():raise ValueError('Cannot find existing local endpoint runner: '+str(runner))
    stamp=datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'_'+uuid.uuid4().hex[:6]
    root=Path(args.output_dir).resolve() if args.output_dir else project/'local_backtest_output'/('reentry_investigation_'+stamp)
    root.mkdir(parents=True,exist_ok=False)
    manifest=dict(schema=SCHEMA,created_utc=stamp,base_command=str(Path(args.base_command)),base_arguments=base,timezone='America/New_York',year=args.year,amd_window=args.amd_window,cases=cases,status=[])
    manifest_path=root/'manifest.json';manifest_path.write_text(json.dumps(manifest,indent=2))
    sections=['# Turning-point reentry investigation','','Trading settings come from the supplied base command. Only tickers, start and end change; diagnostics are opt-in. No reentry filters are disabled. Each window starts flat.','']
    failures=0
    for case in cases:
        ticker=case['ticker'];out=root/ticker;out.mkdir();response=out/'response.json';log=out/'console.log'
        env=dict(os.environ,TRADINGMAGE_REENTRY_DIAGNOSTICS='1',OUTPUT_FILE=str(response),OUTPUT_DIR=str(out))
        command=['bash',str(runner),'run',*case['arguments']]
        print(f"\nRunning {ticker}: {case['start']} → {case['end']}\nFull progress/log: {log}",flush=True)
        try:
            with log.open('w') as f:
                proc=subprocess.Popen(command,cwd=project,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1)
                try:
                    for line in proc.stdout:
                        f.write(line);f.flush()
                        if any(token in line for token in ('Loading ','ERROR','HTTP status','Simulation complete','JSON saved')):print(line.rstrip(),flush=True)
                    code=proc.wait()
                except KeyboardInterrupt:
                    proc.terminate();proc.wait(timeout=30);raise
                finally:
                    proc.stdout.close()
            if code:raise RuntimeError('Endpoint runner exited '+str(code)+'; see console.log')
            sections.append(process_result(response,out,case));manifest['status'].append(dict(ticker=ticker,status='completed'))
            print(ticker+' complete: '+str(out/'summary.md'),flush=True)
        except (ValueError,RuntimeError,OSError) as exc:
            failures+=1;manifest['status'].append(dict(ticker=ticker,status='failed',error=str(exc)));sections.append(f"## {ticker}\n\nRun failed: {exc}\n")
            print(ticker+' FAILED: '+str(exc),file=sys.stderr,flush=True)
        manifest_path.write_text(json.dumps(manifest,indent=2))
    report=root/'investigation.md';report.write_text('\n'.join(sections))
    archive=root.with_suffix('.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for path in sorted(root.rglob('*')):
            if path.is_file():z.write(path,path.relative_to(root))
    print('\nReport: '+str(report)+'\nResults ZIP: '+str(archive),flush=True)
    return 1 if failures else 0

if __name__=='__main__':
    try:raise SystemExit(main())
    except (ValueError,OSError) as exc:print('ERROR: '+str(exc),file=sys.stderr);raise SystemExit(2)
