import pandas as pd


def transform_transactions(raw_transactions: list) -> pd.DataFrame:
    df = pd.json_normalize(raw_transactions)

    df =df[[
        "transactionID",
        "sender",
        "sender_location",
        "beneficiary",
        "beneficiary_location",
        "transaction_amount",
        "transaction_type",
        "transaction_date",
        "transaction_status"
    ]]


    df.columns = [
        "t_ID",
        "sender",
        "s_location",
        "beneficiary",
        "b_location",
        "t_amount",
        "t_type",
        "t_date",
        "t_status"
    ]

    return df

    