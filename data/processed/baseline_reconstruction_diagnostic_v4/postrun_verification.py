import json
from pathlib import Path
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pyarrow.compute as pc
import pandas as pd
root=Path(r'C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics')
out=root/'data/processed/baseline_reconstruction_diagnostic_v4/results'
report=json.loads((out/'diagnostic_report.json').read_text(encoding='utf-8'))
summary={'status':report['status'],'spark':report['runtime'],'source_hashes':report['source_script_sha256'],'variants':{},'saved_recommendation_rows':report['saved_baseline']['rows'],'test_parser_check':report['test_split_comparison'],'edge_checks':{'saved_vs_graph':report['stage_a_graph_edge_check'],'A':report['variants']['A_original_8']['edge_generation']['exact_saved_edge_equivalence'],'B':report['variants']['B_original_16']['edge_generation']['exact_saved_edge_equivalence']},'cross_variant_checks':report['cross_variant_comparisons']}
paths=['top20_ranked_parquet','top25_ranked_parquet','history_pairs_parquet','candidate_pairs_before_seen_parquet','candidate_pairs_after_seen_parquet','all_candidate_scores_for_mismatched_users_parquet','saved_vs_regenerated_mismatches_parquet','cutoff_margins_for_mismatched_users_parquet','per_user_candidate_counts_parquet','regenerated_edges_parquet']
for name in ['A_original_8','B_original_16','C_stage_a_preflight_16']:
    v=out/name; detail={}
    for rel in paths:
        p=v/rel
        if not p.exists(): continue
        d=ds.dataset(str(p),format='parquet')
        detail[rel]={'rows':d.count_rows(),'schema':str(d.schema)}
        if rel in ['top20_ranked_parquet','top25_ranked_parquet','saved_vs_regenerated_mismatches_parquet','cutoff_margins_for_mismatched_users_parquet','per_user_candidate_counts_parquet']:
            t=d.to_table(); detail[rel]['null_counts']={f.name:t.column(f.name).null_count for f in t.schema}
        if rel=='per_user_candidate_counts_parquet':
            df=d.to_table().to_pandas()
            detail[rel]['candidate_distribution']={c:{'min':int(df[c].min()),'p50':float(df[c].median()),'p95':float(df[c].quantile(.95)),'max':int(df[c].max()),'zero_users':int((df[c]==0).sum())} for c in ['pre_seen_candidate_count','filtered_candidate_count']}
    mismatch=next(x for x in report['saved_recommendation_comparison'] if x['variant']==name)
    bad_ids=sorted({x['user_id'] for x in mismatch['mismatch_rows']})
    cs=ds.dataset(str(v/'all_candidate_scores_for_mismatched_users_parquet'),format='parquet')
    table=cs.to_table(filter=ds.field('user_id').isin(bad_ids) & ds.field('candidate_app_id').isin([31110,31120])).to_pandas()
    detail['pair_scores_31110_31120_for_mismatch_users']=table.sort_values(['user_id','candidate_app_id']).to_dict('records')
    detail['mismatches']=mismatch
    summary['variants'][name]=detail
saved=ds.dataset(str(root/'data/processed/shared_audience_baseline_v1/user_recommendations_parquet'),format='parquet')
ids=sorted({x['user_id'] for v in report['saved_recommendation_comparison'] for x in v['mismatch_rows']})
st=saved.to_table(filter=ds.field('user_id').isin(ids)&ds.field('app_id').isin([31110,31120])).to_pandas()
summary['saved_competing_item_scores']=st.sort_values(['user_id','rank']).to_dict('records')
path=out/'postrun_verification.json'
if path.exists(): raise FileExistsError(path)
path.write_text(json.dumps(summary,indent=2,ensure_ascii=False,default=str),encoding='utf-8')
print(path)
