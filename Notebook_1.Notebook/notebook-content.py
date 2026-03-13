# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "a7a4cccb-20ef-4d4d-9921-5ca934b7f91b",
# META       "default_lakehouse_name": "silver",
# META       "default_lakehouse_workspace_id": "59a4e3a4-f86e-4168-b7f8-426b4dabec5b",
# META       "known_lakehouses": [
# META         {
# META           "id": "0fcdbdae-180a-4fc1-9343-4e8819ff70eb"
# META         },
# META         {
# META           "id": "a7a4cccb-20ef-4d4d-9921-5ca934b7f91b"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql import types as T

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# auth_users_b = spark.read.table("ITC_Bronze.auth_users")
cards_b = spark.read.table("bronze.cards")
merchant_b = spark.read.table("bronze.merchant")
topup_b = spark.read.table("bronze.payment_transactions")

clients_b = spark.read.table("bronze.Clients")
creds_b = spark.read.table("bronze.Credentials")
credtype_b = spark.read.table("bronze.CredentialType")
txn_b = spark.read.table("bronze.Transactions")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

settings_schema = T.StructType([
    T.StructField("assets", T.StringType(), True),

    T.StructField(
        "payment",
        T.StructType([
            T.StructField("processor", T.StringType(), True)
        ]),
        True
    ),

    T.StructField(
        "card-types",
        T.ArrayType(
            T.StructType([
                T.StructField("id", T.StringType(), True),
                T.StructField("features", T.ArrayType(T.StringType()), True),
                T.StructField("account-id", T.LongType(), True),
                T.StructField("profile-id", T.LongType(), True),
                T.StructField("credential-type", T.LongType(), True)
            ])
        ),
        True
    )
])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

merchant_s = (
    merchant_b
    .withColumn("merchant_code", F.trim("merchant_code"))
    .withColumn("merchant_name", F.col("name"))
    .withColumn(
        "settings_struct",
        F.from_json("settings", settings_schema)
    )
    .withColumn(
        "payment_processor",
        F.col("settings_struct.payment.processor")
    )
    .select(
        "merchant_code",
        "merchant_name",
        "payment_processor",
        "settings_struct",
        "created_at",
        "updated_at"
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

merchant_s.select(
    "merchant_code",
    "merchant_name",
    "payment_processor",
    "created_at",
    "updated_at"
).show(11, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

merchant_s.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("silver_dim_merchant")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

cards_s = (
    cards_b
    # Stable surrogate key
    .withColumn("card_id", F.col("id").cast("long"))

    # Business fields
    .withColumn("card_number", F.trim(F.col("card")))
    .withColumn("merchant_code", F.trim(F.col("merchant_id")))
    # .withColumn("avro_domain", F.col("avro_domain"))
    .withColumn("status", F.col("status"))
    .withColumn("type", F.col("type"))
    # .withColumn("assigned_to", F.col("assigned_to"))

    # Flags & timestamps
    .withColumn("is_activated", F.col("is_activated").cast("boolean"))
    # .withColumn("activated_at", F.to_timestamp("activated_at"))
    .withColumn("created_at", F.to_timestamp("created_at"))
    .withColumn("updated_at", F.to_timestamp("updated_at"))

    # Final column set
    .select(
        "card_id",
        "card_number",
        "merchant_code",
        # "avro_domain",
        "status",
        "type",
        # "assigned_to",
        "is_activated",
        # "activated_at",
        "created_at",
        "updated_at"
    )
)



cards_s = (
    cards_s
    .join(
        merchant_s.select(
            "merchant_code",
            "merchant_name",
            "payment_processor"
        ),
        on="merchant_code",
        how="left"
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

cards_s.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("silver_dim_card")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

clients_s = (
    clients_b
    # Natural / business key
    .withColumn("person_id", F.col("ID_NO").cast("string"))

    # Profile / classification
    .withColumn("profile_id", F.col("PROFILE").cast("int"))

    # Email normalization (important for joins later)
    .withColumn("email_norm", F.lower(F.trim(F.col("EMail"))))

    # Name attributes
    .withColumn("family_name", F.col("FAMILY"))
    .withColumn("given_name", F.col("GIVEN"))

    # Optional but useful identity fields
    # .withColumn("net_id", F.col("NETID"))
    # .withColumn("grade_level", F.col("GradeLevel"))
    # .withColumn("residency_status", F.col("ResidencyStatus"))

    # Final Silver projection
    .select(
        "person_id",
        "profile_id",
        "email_norm",
        "family_name",
        "given_name",
        # "net_id",
        # "grade_level",
        # "residency_status"
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

clients_s.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("silver_dim_person")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

creds_s = (
    creds_b
    # Link credential to person
    .withColumn("person_id", F.col("ClientID").cast("string"))

    # Credential type
    .withColumn("credential_type_id", F.col("CredentialTypeID").cast("int"))

    # Primary auth value
    .withColumn("auth1", F.col("Auth1").cast("string"))

    # Deterministic credential key (VERY IMPORTANT)
    .withColumn(
        "credential_key",
        F.sha2(
            F.concat_ws(
                "|",
                F.col("ClientID").cast("string"),
                F.col("CredentialTypeID").cast("string"),
                F.col("Auth1").cast("string")
            ),
            256
        )
    )

    # Optional but useful flags
    # .withColumn("is_primary", F.col("PrimaryCredential").cast("boolean"))
    # .withColumn("is_valid", F.col("Valid").cast("boolean"))
    # .withColumn("is_locked", F.col("Locked").cast("boolean"))
    # .withColumn("issued_date", F.to_timestamp("IssuedDate"))
    # .withColumn("last_update", F.to_timestamp("LastUpdate"))

    # Final projection
    .select(
        "credential_key",
        "person_id",
        "credential_type_id",
        "auth1",
        # "is_primary",
        # "is_valid",
        # "is_locked",
        # "issued_date",
        # "last_update"
    )
)




creds_s = (
    creds_s
    .join(
        clients_s.select(
            "person_id",
            "email_norm",
            "profile_id"
        ),
        on="person_id",
        how="left"
    )
)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

creds_s.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("silver_dim_credential")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

topup_s = (
    topup_b
    # Top-up identifier
    .withColumn("topup_id", F.col("id").cast("string"))

    # Card reference (IMPORTANT)
    .withColumn("card_id", F.col("account_code").cast("long"))

    # Amounts
    .withColumn("amount_cents", F.col("amount_cents").cast("long"))
    .withColumn("amount_dollars", F.col("amount_dollars").cast("decimal(10,2)"))
    # .withColumn("currency", F.col("currency"))

     # Status fields
    # .withColumn("stripe_status", F.col("stripe_status"))
    # .withColumn("overall_status", F.col("overall_status"))
    # .withColumn("balance_status", F.col("balance_status"))

    # Email for person join
    .withColumn("email_norm", F.lower(F.trim(F.col("user_email"))))

    # Client reference (optional)
    .withColumn("client_id", F.col("client_id").cast("string"))

    # Timestamps
    .withColumn("created_at", F.to_timestamp("created_at"))
    # .withColumn("stripe_completed_at", F.to_timestamp("stripe_completed_at"))
    # .withColumn("balance_updated_at", F.to_timestamp("balance_updated_at"))

    # Payment details
    # .withColumn("payment_method", F.col("payment_method"))
    # .withColumn("card_last4", F.col("card_last4"))
    # .withColumn("card_brand", F.col("card_brand"))
)



topup_s = (
    topup_s
    .join(
        cards_s.select(
            "card_id",
            "merchant_code",
            "merchant_name",
            "payment_processor"
        ),
        on="card_id",
        how="left"
    )
)


topup_s = (
    topup_s
    .join(
        clients_s.select(
            "person_id",
            "email_norm",
            "profile_id"
        ),
        on="email_norm",
        how="left"
    )
    .drop("email_norm")
)



topup_s = topup_s.select(
    "topup_id",
    "card_id",
    "person_id",
    "profile_id",
    "merchant_code",
    "merchant_name",
    "payment_processor",
    "amount_cents",
    "amount_dollars",
    "client_id",
    # "currency",
    # "stripe_status",
    # "overall_status",
    # "balance_status",
    # "payment_method",
    # "card_brand",
    # "card_last4",
    "created_at",
    # "stripe_completed_at",
    # "balance_updated_at"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

topup_s.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("silver_fact_topup")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spend_s = (
    txn_b
    # Transaction identifier
    .withColumn("txn_id", F.col("ID").cast("string"))

    # Person reference (IMPORTANT)
    .withColumn("person_id", F.col("ID_NO").cast("string"))

    # Transaction number / code
    # .withColumn("txn_number", F.col("TRN_NO").cast("int"))
    # .withColumn("txn_code", F.col("TrnCode").cast("int"))

    # Amount (NOTE: AMOUNT already looks like cents in POS systems)
    .withColumn("txn_amount", F.col("AMOUNT").cast("long"))
    # .withColumn("discount", F.col("DISCOUNT").cast("long"))
    # .withColumn("balance", F.col("BALANCE").cast("long"))

    # Dates
    .withColumn("txn_date", F.to_timestamp("TRN_DATE"))
    # .withColumn("register_date", F.to_timestamp("REG_DATE"))

    # Context fields
    .withColumn("tag_no", F.col("TAG_NO").cast("string"))
    .withColumn("receipt_raw", F.col("Receipt").cast("string"))
    # .withColumn("device_name", F.col("DeviceName").cast("string"))
    # .withColumn("operator_id", F.col("OperatorID").cast("string"))
    # .withColumn("vending_item_id", F.col("VendingItemID").cast("string"))

    # Flags / codes
    # .withColumn("plan_code", F.col("PLAN_CODE").cast("int"))
    # .withColumn("meal_code", F.col("MEAL_CODE").cast("int"))
    # .withColumn("payment_id", F.col("PaymentId").cast("int"))
    # .withColumn("payment_source", F.col("PaymentSource").cast("int"))
)



spend_s = (
    spend_s
    .join(
        clients_s.select(
            "person_id",
            "profile_id",
            "email_norm"
        ),
        on="person_id",
        how="left"
    )
)


spend_s = spend_s.withColumn(
    "tenant_key",
    F.lit(None).cast("string")
)



spend_s = spend_s.select(
    "txn_id",
    # "txn_number",
    # "txn_code",
    "person_id",
    "profile_id",
    "amount",
    # "discount",
    # "balance",
    "txn_date",
    # "register_date",
    "tag_no",
    # "plan_code",
    # "meal_code",
    # "payment_id",
    # "payment_source",
    # "device_name",
    # "operator_id",
    # "vending_item_id",
    "receipt_raw",
    "tenant_key"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spend_s.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("silver_fact_spend")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bridge_person_card = (
    spark.table("silver_fact_topup")
    .select(
        F.col("person_id").cast("string"),
        F.col("card_id").cast("long"),
        F.col("created_at").cast("timestamp")
    )
    # Only keep valid links
    .where(
        F.col("person_id").isNotNull() &
        F.col("card_id").isNotNull()
    )
    # One row per person–card pair
    .groupBy(
        "person_id",
        "card_id"
    )
    # First and last time this person used this card
    .agg(
        F.min("created_at").alias("first_seen_at"),
        F.max("created_at").alias("last_seen_at")
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bridge_person_card.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("silver_bridge_person_card")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
