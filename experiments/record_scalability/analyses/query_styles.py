"""Shared query order and styling for record scalability plots."""

LABELS = {
    "uid_lookup": "lookup",
    "uid_with_features": "with features",
    "uid_with_features_atomic": "with features in a transaction",
    "uid_with_features_raw": "raw SQL scalar features",
    "uid_batch_with_features": "batch with features",
    "recent_by_treatment_started_at": "latest 100 by treatment time",
    "recent_by_created_at": "latest 100 by creation time",
    "recent_by_extra_data_treatment_started_at": "latest 100 by treatment time in extra_data",
    "interventions_by_gene": "gene filter",
    "interventions_by_protocol": "protocol filter",
    "interventions_by_treatment_window": "treatment window filter",
    "interventions_by_gene_join": "gene filter (Django join)",
    "interventions_by_gene_protocol_time": "gene, protocol and time filter",
}

COLORS = {
    "uid_lookup": "#1f77b4",
    "uid_with_features": "#ff7f0e",
    "uid_with_features_atomic": "#bcbd22",
    "uid_with_features_raw": "#e377c2",
    "uid_batch_with_features": "#2ca02c",
    "recent_by_treatment_started_at": "#9467bd",
    "recent_by_created_at": "#d62728",
    "recent_by_extra_data_treatment_started_at": "#7f7f7f",
    "interventions_by_gene": "#17becf",
    "interventions_by_protocol": "#393b79",
    "interventions_by_treatment_window": "#637939",
    "interventions_by_gene_join": "#843c39",
    "interventions_by_gene_protocol_time": "#8c564b",
}
