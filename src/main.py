import pandas as pd

print("Azure + Snowflake Pipeline Running Successfully")

df = pd.read_csv("data/claims.csv")

# Transformation
df["amount_after_tax"] = df["amount"] * 1.10

print(df)