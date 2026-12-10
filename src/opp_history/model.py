"""Business constants shared by every layer of the pipeline."""

# Opportunity stages, aligned with the Salesforce default sales process.
# (stage_name, stage_order, default_probability, forecast_category, is_closed, is_won)
STAGES = [
    ("Prospecting", 1, 10, "Pipeline", False, False),
    ("Qualification", 2, 20, "Pipeline", False, False),
    ("Needs Analysis", 3, 40, "Pipeline", False, False),
    ("Proposal/Price Quote", 4, 60, "Best Case", False, False),
    ("Negotiation/Review", 5, 80, "Commit", False, False),
    ("Closed Won", 6, 100, "Closed", True, True),
    ("Closed Lost", 7, 0, "Omitted", True, False),
]
STAGE_NAMES = [s[0] for s in STAGES]
OPEN_STAGES = [s[0] for s in STAGES if not s[4]]
CLOSED_STAGES = [s[0] for s in STAGES if s[4]]

# Salesforce API field -> silver column name
API_TO_SILVER = {
    "Id": "opportunity_id",
    "Name": "opportunity_name",
    "AccountId": "account_id",
    "OwnerId": "owner_id",
    "StageName": "stage_name",
    "Amount": "amount",
    "CurrencyIsoCode": "currency_code",
    "Probability": "probability",
    "ForecastCategoryName": "forecast_category",
    "CloseDate": "close_date",
    "IsClosed": "is_closed",
    "IsWon": "is_won",
    "Type": "opportunity_type",
    "LeadSource": "lead_source",
    "CreatedDate": "created_ts",
    "LastModifiedDate": "last_modified_ts",
}
API_FIELDS = list(API_TO_SILVER)

# Columns whose change creates a new SCD2 version.
TRACKED_COLS = [
    "opportunity_name",
    "account_id",
    "owner_id",
    "stage_name",
    "amount",
    "currency_code",
    "probability",
    "forecast_category",
    "close_date",
    "is_closed",
    "is_won",
    "opportunity_type",
]
# Descriptive columns carried along without creating versions.
UNTRACKED_COLS = ["lead_source", "created_ts"]
ATTRIBUTE_COLS = ["opportunity_id"] + TRACKED_COLS + UNTRACKED_COLS

# Table names (Lakehouse "Tables/" area)
BRONZE = "bronze_sf_opportunity"
SILVER_CHANGES = "silver_sf_opportunity_changes"
SILVER_QUARANTINE = "silver_sf_opportunity_quarantine"
SILVER_HISTORY = "silver_opportunity_history"  # SCD Type 2
GOLD_SNAPSHOT = "gold_fact_opportunity_snapshot_daily"
GOLD_TRANSITIONS = "gold_fact_stage_transition"
GOLD_DIM_OPPORTUNITY = "gold_dim_opportunity"
GOLD_DIM_DATE = "gold_dim_date"
GOLD_DIM_STAGE = "gold_dim_stage"
OPS_RUNS = "ops_pipeline_runs"

LANDING_PARTS = ("landing", "salesforce", "opportunity")
