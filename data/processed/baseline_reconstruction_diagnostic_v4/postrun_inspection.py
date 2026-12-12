import json
from pathlib import Path
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pandas as pd

root=Path(r'C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics')
out=root/'data/processed/baseline_reconstruction_diagnostic_v4/results'
report=json.loads((out/'diagnostic_report.json').read_text(encoding='utf-8'))
summary={}
for name in ['A_original_8','B_original_16','C_stage_a_preflight_16']:
    v=out/name
    summary[name]={}
    for short in ['top20_ranked_parquet','top25_ranked_parquet','saved_vs_regenerated_mismatches_parquet','cutoff_margins_for_mismatched_users_parquet','per_user_candidate_counts_parquet','all_candidate_scores_for_mismatched_users_parquet']:
        p=v/short
        if not p.exists(): continue
        d=ds.dataset(str(p),format='parquet')
        summary[name][short]={'rows':d.count_rows(),'schema':str(d.schema)}
        if short in ['top20_ranked_parquet','top25_ranked_parquet','saved_vs_regenerated_mismatches_parquet','cutoff_margins_for_mismatched_users_parquet','per_user_candidate_counts_parquet']:
            t=d.to_table()
            summary[name][short]['nulls']={f.name:t.column(f.name).null_count for f in t.schema}
    mismatch=next(x for x in report['saved_recommendation_comparison'] if x['variant']==name)
    ids=sorted({x['user_id'] for x in mismatch['mismatch_rows']})
    summary[name]['affected_users']={u:{'mismatches':[x for x in mismatch['mismatch_rows'] if x['user_id']==u], 'comparison_items':{}} for u in ids}
    sc=ds.dataset(str(v/'all_candidate_scores_for_mismatched_users_parquet'),format='parquet').to_table(filter=ds.field('user_id').isin(ids)).to_pandas()
    top=ds.dataset(str(v/'top25_ranked_parquet'),format='parquet').to_table(filter=ds.field('user_id').isin(ids)).to_pandas()
    for u in ids:
        target=sc[(sc.user_id==u)&sc.candidate_app_id.isin([31110,31120])].sort_values('candidate_app_id')
        ranks=top[(top.user_id==u)&top.candidate_app_id.isin([31110,31120])].sort_values('rank')
        summary[name]['affected_users'][u]['comparison_items']={'scores':target.to_dict('records'),'ranks':ranks.to_dict('records')}

saved=ds.dataset(str(root/'data/processed/shared_audience_baseline_v1/user_recommendations_parquet'),format='parquet')
ids=sorted({x['user_id'] for v in report['saved_recommendation_comparison'] for x in v['mismatch_rows']})
saved_rows=saved.to_table(filter=ds.field('user_id').isin(ids)).to_pandas()
summary['saved_rows_for_mismatch_users']={u:saved_rows[(saved_rows.user_id==u)&saved_rows.app_id.isin([31110,31120])].sort_values('rank').to_dict('records') for u in ids}
print(json.dumps(summary,indent=2,default=str))
