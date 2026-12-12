import json
from pathlib import Path
import pyarrow.dataset as ds
root=Path(r'C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics')
out=root/'data/processed/baseline_reconstruction_diagnostic_v4/results'
report=json.loads((out/'diagnostic_report.json').read_text(encoding='utf-8'))
ids=sorted({x['user_id'] for v in report['saved_recommendation_comparison'] for x in v['mismatch_rows']})
apps=[31110,31120]
result={}
for name in ['A_original_8','B_original_16','C_stage_a_preflight_16']:
 d=ds.dataset(str(out/name/'top25_ranked_parquet'),format='parquet')
 t=d.to_table(filter=ds.field('user_id').isin(ids)&ds.field('candidate_app_id').isin(apps))
 result[name]=t.to_pylist()
d=ds.dataset(str(root/'data/processed/shared_audience_baseline_v1/user_recommendations_parquet'),format='parquet')
result['saved_baseline']=d.to_table(filter=ds.field('user_id').isin(ids)&ds.field('app_id').isin(apps)).to_pylist()
p=out/'candidate_pair_scores_all_mismatch_users.json'
if p.exists(): raise FileExistsError(p)
p.write_text(json.dumps({'users':ids,'app_ids':apps,'rows':result},indent=2),encoding='utf-8')
print(p)
