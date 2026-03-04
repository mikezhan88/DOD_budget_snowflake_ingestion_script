from dotenv import load_dotenv
load_dotenv()

import os
import pandas as pd
import re
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

df = pd.read_csv(r"C:\Users\mikez\Documents\Foundry\fully_completed\RDTE\R-2\r2_structured_data.csv", dtype=str, low_memory=False)

# Normalize
cleaned = []
for c in df.columns:
    col = c.upper().strip()
    col = col.replace(" ", "_").replace("-", "_").replace(".", "_")
    col = col.replace("(", "").replace(")", "").replace("/", "_")
    col = col.replace("'", "").replace('"', "").replace(",", "")
    col = re.sub("_+", "_", col)
    col = col.strip("_")
    cleaned.append(col)
df.columns = cleaned

# Fix R_1_ prefix
renames = {}
for col in df.columns:
    if col.startswith("R_1_"):
        renames[col] = "R1" + col[3:]
if renames:
    df = df.rename(columns=renames)
if "R1_PROGRAM_ELEMENTNUMBER" in df.columns:
    df = df.rename(columns={"R1_PROGRAM_ELEMENTNUMBER": "R1_PROGRAM_ELEMENT_NUMBER"})
if "R1_PROGRAM_ELEMENTNAME" in df.columns:
    df = df.rename(columns={"R1_PROGRAM_ELEMENTNAME": "R1_PROGRAM_ELEMENT_NAME"})

# Map verbose CSV columns to DDL column names
R2_COLUMN_MAP = {
    "A_MISSION_DESCRIPTION_AND_BUDGET_ITEM_JUSTIFICATION": "A_MISSION_DESCRIPTION",
    "B_PROGRAM_CHANGE_SUMMARY_IN_MILLIONS_THE_LINE_ITEM": "B_PROGRAM_CHANGE_SUMMARY_IN_MILLIONS",
    "C_PLANNED_PROGRAM_TITLE_DO_THIS_PER_TITLE": "C_PLANNED_PROGRAM_TITLE",
    "C_PLANNED_PROGRAM_TITLE_DESCRIPTION_DO_THIS_PER_TITLE": "C_PLANNED_PROGRAM_TITLE_DESCRIPTION",
    "C_PLANNED_PROGRAM_TITLE_CURRENT_FISCAL_YEAR_PLANS_DO_THIS_PER_TITLE": "C_PLANNED_PROGRAM_TITLE_CURRENT_FY_PLANS",
    "C_PLANNED_PROGRAM_TITLE_CURRENT_FISCAL_YEAR_TOTALDO_THIS_PER_TITLE": "C_PLANNED_PROGRAM_TITLE_CURRENT_FY_TOTAL",
    "C_PREVIOUS_TO_CURRENT_FISCAL_YEAR_INCREASE_DECREASE_STATEMENT": "C_PREVIOUS_TO_CURRENT_FY_INCREASE_DECREASE",
    "D_OTHER_PROGRAM_TITLE_DO_THIS_PER_TITLE": "D_OTHER_PROGRAM_TITLE",
    "D_OTHER_PROGRAM_TITLE_DESCRIPTION_DO_THIS_PER_TITLE": "D_OTHER_PROGRAM_TITLE_DESCRIPTION",
    "D_OTHER_PROGRAM_TITLE_CURRENT_FISCAL_YEAR_PLANS_DO_THIS_PER_TITLE": "D_OTHER_PROGRAM_TITLE_CURRENT_FY_PLANS",
    "D_OTHER_PROGRAM_TITLE_CURRENT_FISCAL_YEAR_TOTALDO_THIS_PER_TITLE": "D_OTHER_PROGRAM_TITLE_CURRENT_FY_TOTAL",
    "D_PREVIOUS_TO_CURRENT_FISCAL_YEAR_INCREASE_DECREASE_STATEMENT": "D_PREVIOUS_TO_CURRENT_FY_INCREASE_DECREASE",
}
df = df.rename(columns=R2_COLUMN_MAP)

df["_SOURCE_FILE"] = "r2_structured_data.csv"
df["_LOAD_TIMESTAMP"] = pd.Timestamp.now().isoformat()

print("Final columns being sent to Snowflake:")
for i, col in enumerate(df.columns):
    print(f"  {i+1}. {col}")

SF_CONFIG = {
    "account": os.environ["SNOWFLAKE_ACCOUNT"],
    "user": os.environ["SNOWFLAKE_USER"],
    "password": os.environ["SNOWFLAKE_PASSWORD"],
    "database": "FOUNDRY",
    "schema": "RAW",
    "warehouse": "LOAD_WH",
    "role": "ACCOUNTADMIN",
}

conn = snowflake.connector.connect(**SF_CONFIG)
success, nchunks, nrows, _ = write_pandas(conn, df, "RAW_R2", database="FOUNDRY", schema="RAW", auto_create_table=True, overwrite=False, quote_identifiers=False)
print(f"\n{'OK' if success else 'FAIL'}: {nrows} rows")
conn.close()