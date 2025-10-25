# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *
from conf_class import Table_nba_nbo
# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def join_traffic_voice_in_out_to_msisdn_base(df_msisdn_base, df_traffic_voice_in_out):

    df = (
        df_msisdn_base.join(
            df_traffic_voice_in_out,
            [df_msisdn_base.msisdn == df_traffic_voice_in_out.msisdn,
            df_msisdn_base.date == df_traffic_voice_in_out.date],
            "left")
        .drop(df_traffic_voice_in_out.msisdn)
        .drop(df_traffic_voice_in_out.date)
        .drop(df_traffic_voice_in_out.ACTIV_date)
        # .drop(df_traffic_voice_in_out.year)
        # .drop(df_traffic_voice_in_out.month)
        # .drop(df_traffic_voice_in_out.day)
    )
    
    return df

def join_traffic_sms_to_msisdn_base(df_msisdn_base, df_traffic_sms):

    df = (
        df_msisdn_base.join(
            df_traffic_sms,
            [df_msisdn_base.msisdn == df_traffic_sms.msisdn,
            df_msisdn_base.date == df_traffic_sms.date],
            "left")
        .drop(df_traffic_sms.msisdn)
        .drop(df_traffic_sms.date)
        .drop(df_traffic_sms.ACTIV_date)
        # .drop(df_traffic_sms.year)
        # .drop(df_traffic_sms.month)
        # .drop(df_traffic_sms.day)
    )
    
    return df

def join_traffic_data_to_msisdn_base(df_msisdn_base, df_traffic_data):

    df = (
        df_msisdn_base.join(
            df_traffic_data,
            [df_msisdn_base.msisdn == df_traffic_data.msisdn,
            df_msisdn_base.date == df_traffic_data.date],
            "left")
        .drop(df_traffic_data.msisdn)
        .drop(df_traffic_data.date)
        .drop(df_traffic_data.ACTIV_date)
        # .drop(df_traffic_data.year)
        # .drop(df_traffic_data.month)
        # .drop(df_traffic_data.day)
    )
    
    ### Ghita @Clem: à supprimer à terme, vient compenser un oubli de renommer "FREQ" en "AVG" pour ces deux colonnes de traffic_data
    if "EVOL_FREQ_DAYS_NO_TRAFFIC_DATA_2M-vs-3M" in df.columns:
        df = df.withColumnRenamed("EVOL_FREQ_DAYS_NO_TRAFFIC_DATA_2M-vs-3M", "EVOL_AVG_DAYS_NO_TRAFFIC_DATA_2M-vs-3M")
    if "EVOL_FREQ_DAYS_NO_TRAFFIC_DATA_1M-vs-2M" in df.columns:
        df = df.withColumnRenamed("EVOL_FREQ_DAYS_NO_TRAFFIC_DATA_1M-vs-2M", "EVOL_AVG_DAYS_NO_TRAFFIC_DATA_1M-vs-2M")
    ###
    
    return df

def join_refill_to_msisdn_base(df_msisdn_base, df_refill):

    df = (
        df_msisdn_base.join(
            df_refill,
            [df_msisdn_base.msisdn == df_refill.msisdn,
            df_msisdn_base.date == df_refill.date],
            "left")
        .drop(df_refill.msisdn)
        .drop(df_refill.date)
        # .drop(df_refill.year)
        # .drop(df_refill.month)
        # .drop(df_refill.day)
    )
    
    return df

def join_sc_to_msisdn_base(df_msisdn_base, df_sc):

    df = (
        df_msisdn_base.join(
            df_sc,
            [df_msisdn_base.msisdn == df_sc.msisdn,
            df_msisdn_base.date == df_sc.date],
            "left")
        .drop(df_sc.msisdn)
        .drop(df_sc.date)
        # .drop(df_sc.year)
        # .drop(df_sc.month)
        # .drop(df_sc.day)
    )
    
    return df

def join_msisdn_base_features_to_msisdn_base(df_msisdn_base, df_msisdn_base_features):

    df = (
        df_msisdn_base.join(
            df_msisdn_base_features,
            [df_msisdn_base.msisdn == df_msisdn_base_features.msisdn,
            df_msisdn_base.date == df_msisdn_base_features.date],
            "left")
        .drop(df_msisdn_base_features.msisdn)
        .drop(df_msisdn_base_features.date)
        .drop(df_msisdn_base_features.bill)
        .drop(df_msisdn_base_features.TENURE)
        # .drop(df_msisdn_base_features.year)
        # .drop(df_msisdn_base_features.month)
        # .drop(df_msisdn_base_features.day)
    )
    
    return df

def clean_join_traffic_voice_in_out_to_msisdn_base(df):

    cols_to_fillna_0 = [
        'AVG_COUNT_TRAFFIC_VOICE_OUT_3M', 'AVG_COUNT_TRAFFIC_VOICE_OUT_2M', 'AVG_COUNT_TRAFFIC_VOICE_OUT_1M',
        'EVOL_AVG_COUNT_TRAFFIC_VOICE_OUT_2M-vs-3M', 'EVOL_AVG_COUNT_TRAFFIC_VOICE_OUT_1M-vs-2M',
        'AVG_DUR_TRAFFIC_VOICE_OUT_3M', 'AVG_DUR_TRAFFIC_VOICE_OUT_2M', 'AVG_DUR_TRAFFIC_VOICE_OUT_1M',
        'EVOL_AVG_DUR_TRAFFIC_VOICE_OUT_2M-vs-3M', 'EVOL_AVG_DUR_TRAFFIC_VOICE_OUT_1M-vs-2M',
        'EVOL_AVG_DAYS_NO_TRAFFIC_VOICE_OUT_2M-vs-3M', 'EVOL_AVG_DAYS_NO_TRAFFIC_VOICE_OUT_1M-vs-2M',
        'AVG_COUNT_TRAFFIC_VOICE_IN_3M', 'AVG_COUNT_TRAFFIC_VOICE_IN_2M', 'AVG_COUNT_TRAFFIC_VOICE_IN_1M',
        'EVOL_AVG_COUNT_TRAFFIC_VOICE_IN_2M-vs-3M', 'EVOL_AVG_COUNT_TRAFFIC_VOICE_IN_1M-vs-2M',
        'AVG_DUR_TRAFFIC_VOICE_IN_3M', 'AVG_DUR_TRAFFIC_VOICE_IN_2M', 'AVG_DUR_TRAFFIC_VOICE_IN_1M',
        'EVOL_AVG_DUR_TRAFFIC_VOICE_IN_2M-vs-3M', 'EVOL_AVG_DUR_TRAFFIC_VOICE_IN_1M-vs-2M',
        'EVOL_AVG_DAYS_NO_TRAFFIC_VOICE_IN_2M-vs-3M', 'EVOL_AVG_DAYS_NO_TRAFFIC_VOICE_IN_1M-vs-2M',
        'AVG_COUNT_TRAFFIC_VOICE_3M', 'AVG_COUNT_TRAFFIC_VOICE_2M', 'AVG_COUNT_TRAFFIC_VOICE_1M',
        'EVOL_AVG_COUNT_TRAFFIC_VOICE_2M-vs-3M', 'EVOL_AVG_COUNT_TRAFFIC_VOICE_1M-vs-2M',
        'AVG_DUR_TRAFFIC_VOICE_3M', 'AVG_DUR_TRAFFIC_VOICE_2M', 'AVG_DUR_TRAFFIC_VOICE_1M',
        'EVOL_AVG_DUR_TRAFFIC_VOICE_2M-vs-3M', 'EVOL_AVG_DUR_TRAFFIC_VOICE_1M-vs-2M',
        'EVOL_AVG_DAYS_NO_TRAFFIC_VOICE_2M-vs-3M', 'EVOL_AVG_DAYS_NO_TRAFFIC_VOICE_1M-vs-2M',
        "AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_3M", "AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_2M", "AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_1M",
        "EVOL_AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_2M_vs_3M", "EVOL_AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_1M_vs_2M",
        "AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_3M", "AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_2M", "AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_1M",
        "EVOL_AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_2M_vs_3M", "EVOL_AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_1M_vs_2M",
    ]
       
    cols_to_fillna_1 = [
        'AVG_DAYS_NO_TRAFFIC_VOICE_OUT_3M', 'AVG_DAYS_NO_TRAFFIC_VOICE_OUT_2M', 'AVG_DAYS_NO_TRAFFIC_VOICE_OUT_1M',
        'AVG_DAYS_NO_TRAFFIC_VOICE_IN_3M', 'AVG_DAYS_NO_TRAFFIC_VOICE_IN_2M', 'AVG_DAYS_NO_TRAFFIC_VOICE_IN_1M',
        'AVG_DAYS_NO_TRAFFIC_VOICE_3M', 'AVG_DAYS_NO_TRAFFIC_VOICE_2M', 'AVG_DAYS_NO_TRAFFIC_VOICE_1M'
    ]
    
    df = df.fillna(0, subset=cols_to_fillna_0)
    df = df.fillna(1, subset=cols_to_fillna_1)
    
    df = (
        df.withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-3',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-3').isNull(),
                   F.datediff(F.date_add(F.col("date"),-60),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-3')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-2',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-2').isNull(),
                   F.datediff(F.date_add(F.col("date"),-30),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-2')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-1',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-1').isNull(),
                   F.datediff(F.col("date"),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-1')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-3',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-3').isNull(),
                   F.datediff(F.date_add(F.col("date"),-60),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-3')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-2',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-2').isNull(),
                   F.datediff(F.date_add(F.col("date"),-30),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-2')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-1',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-1').isNull(),
                   F.datediff(F.col("date"),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-1')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-3',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-3').isNull(),
                   F.datediff(F.date_add(F.col("date"),-60),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-3')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2').isNull(),
                   F.datediff(F.date_add(F.col("date"),-30),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-1',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-1').isNull(),
                   F.datediff(F.col("date"),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-1')))
        )
    
    df = (
        df.withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-2_vs_M-3',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-2")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-3"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-1_vs_M-2',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-1")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-2"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-2_vs_M-3',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-2")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-3"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-1_vs_M-2',
            F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-1")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-2"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2_vs_M-3',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-3"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-1_vs_M-2',
            F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-1")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2"))
        )
    
    return df

def clean_join_traffic_sms_to_msisdn_base(df):

    cols_to_fillna_0 = [
        "AVG_COUNT_TRAFFIC_SMS_OUT_3M", "AVG_COUNT_TRAFFIC_SMS_OUT_2M", "AVG_COUNT_TRAFFIC_SMS_OUT_1M",
        "EVOL_AVG_COUNT_TRAFFIC_SMS_OUT_2M-vs-3M", "EVOL_AVG_COUNT_TRAFFIC_SMS_OUT_1M-vs-2M",
        "AVG_COUNT_TRAFFIC_SMS_IN_3M", "AVG_COUNT_TRAFFIC_SMS_IN_2M", "AVG_COUNT_TRAFFIC_SMS_IN_1M",
        "EVOL_AVG_COUNT_TRAFFIC_SMS_IN_2M-vs-3M", "EVOL_AVG_COUNT_TRAFFIC_SMS_IN_1M-vs-2M",
        "EVOL_AVG_DAYS_NO_TRAFFIC_SMS_OUT_2M-vs-3M", "EVOL_AVG_DAYS_NO_TRAFFIC_SMS_OUT_1M-vs-2M",
        "EVOL_AVG_DAYS_NO_TRAFFIC_SMS_IN_2M-vs-3M", "EVOL_AVG_DAYS_NO_TRAFFIC_SMS_IN_1M-vs-2M",
        "AVG_COUNT_TRAFFIC_SMS_3M", "AVG_COUNT_TRAFFIC_SMS_2M", "AVG_COUNT_TRAFFIC_SMS_1M",
        "EVOL_AVG_COUNT_TRAFFIC_SMS_2M-vs-3M", "EVOL_AVG_COUNT_TRAFFIC_SMS_1M-vs-2M",
        "EVOL_AVG_DAYS_NO_TRAFFIC_SMS_2M-vs-3M", "EVOL_AVG_DAYS_NO_TRAFFIC_SMS_1M-vs-2M",
        "AVG_COUNT_TRAFFIC_SMS_OUT_vs_IN_3M", "AVG_COUNT_TRAFFIC_SMS_OUT_vs_IN_2M", "AVG_COUNT_TRAFFIC_SMS_OUT_vs_IN_1M",
        "EVOL_AVG_COUNT_TRAFFIC_SMS_OUT_vs_IN_2M_vs_3M", "EVOL_AVG_COUNT_TRAFFIC_SMS_OUT_vs_IN_1M_vs_2M"
    ]
       
    cols_to_fillna_1 = [
        "AVG_DAYS_NO_TRAFFIC_SMS_OUT_3M", "AVG_DAYS_NO_TRAFFIC_SMS_OUT_2M", "AVG_DAYS_NO_TRAFFIC_SMS_OUT_1M",
        "AVG_DAYS_NO_TRAFFIC_SMS_IN_3M", "AVG_DAYS_NO_TRAFFIC_SMS_IN_3M", "AVG_DAYS_NO_TRAFFIC_SMS_IN_3M",
        "AVG_DAYS_NO_TRAFFIC_SMS_3M", "AVG_DAYS_NO_TRAFFIC_SMS_2M", "AVG_DAYS_NO_TRAFFIC_SMS_1M"
    ]
    
    df = df.fillna(0, subset=cols_to_fillna_0)
    df = df.fillna(1, subset=cols_to_fillna_1)
    
    df = (
        df.withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-3',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-3').isNull(),
                   F.datediff(F.date_add(F.col("date"),-60),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-3')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-2',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-2').isNull(),
                   F.datediff(F.date_add(F.col("date"),-30),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-2')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-1',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-1').isNull(),
                   F.datediff(F.col("date"),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-1')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-3',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-3').isNull(),
                   F.datediff(F.date_add(F.col("date"),-60),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-3')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-2',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-2').isNull(),
                   F.datediff(F.date_add(F.col("date"),-30),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-2')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-1',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-1').isNull(),
                   F.datediff(F.col("date"),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-1')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-3',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-3').isNull(),
                   F.datediff(F.date_add(F.col("date"),-60),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-3')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-2',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-2').isNull(),
                   F.datediff(F.date_add(F.col("date"),-30),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-2')))
        .withColumn(
            'MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-1',
            F.when(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-1').isNull(),
                   F.datediff(F.col("date"),F.col("ACTIV_date")))
            .otherwise(F.col('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-1')))
    )
    
    df = (
        df.withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-2_vs_M-3',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-2")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-3"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-1_vs_M-2',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-1")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-2"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-2_vs_M-3',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-2")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-3"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-1_vs_M-2',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-1")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-2"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-2_vs_M-3',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-2")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-3"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-1_vs_M-2',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-1")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-2"))        
    )
    
    return df

def clean_join_traffic_data_to_msisdn_base(df):

    cols_to_fillna_0 = [
        "AVG_VOLUME_TRAFFIC_DATA_3M", "AVG_VOLUME_TRAFFIC_DATA_2M", "AVG_VOLUME_TRAFFIC_DATA_1M",
        "EVOL_AVG_VOLUME_TRAFFIC_DATA_2M-vs-3M", "EVOL_AVG_VOLUME_TRAFFIC_DATA_1M-vs-2M",
        "EVOL_AVG_DAYS_NO_TRAFFIC_DATA_2M-vs-3M", "EVOL_AVG_DAYS_NO_TRAFFIC_DATA_1M-vs-2M"
    ]
       
    cols_to_fillna_1 = [
        "AVG_NO_TRAFFIC_DATA_3M", "AVG_NO_TRAFFIC_DATA_2M", "AVG_NO_TRAFFIC_DATA_1M"
    ]
    
    df = df.fillna(0, subset=cols_to_fillna_0)
    df = df.fillna(1, subset=cols_to_fillna_1)
    
    df = (
        df.withColumn(
            "MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-3",
            F.when(F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-3").isNull(),
                   F.datediff(F.date_add(F.col("date"),-60),F.col("ACTIV_date")))
            .otherwise(F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-3")))
        .withColumn(
            "MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2",
            F.when(F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2").isNull(),
                   F.datediff(F.date_add(F.col("date"),-30),F.col("ACTIV_date")))
            .otherwise(F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2")))
        .withColumn(
            "MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-1",
            F.when(F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-1").isNull(),
                   F.datediff(F.col("date"),F.col("ACTIV_date")))
            .otherwise(F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-1")))
    )
    
    df = (
        df.withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2_vs_M-3',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-3"))
        .withColumn(
            'EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-1_vs_M-2',
             F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-1")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2"))       
    )
    
    return df

def clean_join_refill_to_msisdn_base(df):

    cols_to_fillna_0 = [
        "AVG_COUNT_REFILL_3M", "AVG_COUNT_REFILL_2M", "AVG_COUNT_REFILL_1M",
        "EVOL_AVG_REFILL_2M-vs-3M", "EVOL_AVG_REFILL_1M-vs-2M",
        "AVG_VOLUME_REFILL_3M", "AVG_VOLUME_REFILL_2M", "AVG_VOLUME_REFILL_1M",
        "EVOL_AVG_REFILL_2M-vs-3M", "EVOL_AVG_REFILL_1M-vs-2M"
    ]
    
    df = df.fillna(0, subset=cols_to_fillna_0)
    
    return df

def clean_join_sc_to_msisdn_base(df):

    cols_to_fillna_0 = [
        "COUNT_SC_CHANGE_3M", "COUNT_SC_CHANGE_2M", "COUNT_SC_CHANGE_1M",
        "COUNT_UPGRADE_VOICE_3M", "COUNT_UPGRADE_VOICE_2M", "COUNT_UPGRADE_VOICE_1M",
        "COUNT_DOWNGRADE_VOICE_3M", "COUNT_DOWNGRADE_VOICE_2M", "COUNT_DOWNGRADE_VOICE_1M",
        "COUNT_UPGRADE_DATA_3M", "COUNT_UPGRADE_DATA_2M", "COUNT_UPGRADE_DATA_1M",
        "COUNT_DOWNGRADE_DATA_3M", "COUNT_DOWNGRADE_DATA_2M", "COUNT_DOWNGRADE_DATA_1M",        
        "COUNT_UPGRADE_PRICE_3M", "COUNT_UPGRADE_PRICE_2M", "COUNT_UPGRADE_PRICE_1M",
        "COUNT_DOWNGRADE_PRICE_3M", "COUNT_DOWNGRADE_PRICE_2M", "COUNT_DOWNGRADE_PRICE_1M",
        "DELTA_VOICE_3M", "DELTA_VOICE_2M", "DELTA_VOICE_1M",
        "DELTA_DATA_3M", "DELTA_DATA_2M", "DELTA_DATA_1M",
        "DELTA_PRICE_3M", "DELTA_PRICE_2M", "DELTA_PRICE_1M",
        "DELTA_VOICE_LATEST_SC_CHANGE_3M",
        "DELTA_DATA_LATEST_SC_CHANGE_3M",
        "DELTA_PRICE_LATEST_SC_CHANGE_3M"
    ]
    
    cols_to_fillna_90 = ["COUNT_STABLE_VOICE_3M", "COUNT_STABLE_DATA_3M", "COUNT_STABLE_PRICE_3M"]

    cols_to_fillna_60 = ["COUNT_STABLE_VOICE_2M", "COUNT_STABLE_DATA_2M", "COUNT_STABLE_PRICE_2M"]

    cols_to_fillna_30 = ["COUNT_STABLE_VOICE_1M", "COUNT_STABLE_DATA_1M", "COUNT_STABLE_PRICE_1M"]
    
    df = df.fillna(0, subset=cols_to_fillna_0)
    df = df.fillna(90, subset=cols_to_fillna_90)
    df = df.fillna(60, subset=cols_to_fillna_60)
    df = df.fillna(30, subset=cols_to_fillna_30)
    
    return df
   
# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(agent_table):
    
    begin_date = datetime.datetime.strptime(get_last_table_extract(agent_table.GCP_PATH['raw-data']['path'],'traffic_data',agent_table.extraction_date).split('_')[0],'%Y%m%d')
    
    interval_preproc = (agent_table.extraction_date - begin_date.date()).days
    
    # Find features engineering path according to interval_preproc duration
    agent_table.features_engineering_interval_path(agent_table.extraction_date,interval_preproc)
    
    # Retrieve paths post-feature engineering
    # path_msisdn_base = generate_feature_eng_path_ini(source_table_name="msisdn_base", step="final")
    # path_traffic_voice_in_out = generate_feature_eng_path_ini(source_table_name="traffic_voice_in_out", step="final")
    # path_traffic_sms_features = generate_feature_eng_path_ini(source_table_name="traffic_sms", step="final")
    # path_traffic_data_features = generate_feature_eng_path_ini(source_table_name="traffic_data", step="final")
    # path_refill_features = generate_feature_eng_path_ini(source_table_name="refill", step="final")
    # path_sc_features = generate_feature_eng_path_ini(source_table_name="sc_merge", step="final")
    
    print("MSISDN_BASE ~~~")
    print("   loading features table ...")
    # df = spark.read.parquet(path_msisdn_base)
    df = spark.read.parquet(*agent_table.TABLE_DICT['msisdn_base']['features-engineering'])
    
    print("TRAFFIC_VOICE_IN_OUT ~~~")
    print("   loading features table ...")
    # df_traffic_voice_in_out = spark.read.parquet(path_traffic_voice_in_out)
    df_traffic_voice_in_out = spark.read.parquet(*agent_table.TABLE_DICT['traffic_voice_in_out']['features-engineering'])
    print("   joining to msisdn_base ...")
    df = join_traffic_voice_in_out_to_msisdn_base(df, df_traffic_voice_in_out)
    print("   cleaning table post-join ...")
    df = clean_join_traffic_voice_in_out_to_msisdn_base(df)
    # print("   saving joined table ...")
    # # output_path = generate_merge_features_path_ini(step=0)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("   done.")

    print("TRAFFIC_SMS ~~~")
    print("   loading features table ...")
    # df = spark.read.parquet(generate_merge_features_path_ini(step=0))
    # df_traffic_sms = spark.read.parquet(path_traffic_sms_features)
    df_traffic_sms = spark.read.parquet(*agent_table.TABLE_DICT['traffic_sms']['features-engineering'])
    print("   joining to msisdn_base ...")
    df = join_traffic_sms_to_msisdn_base(df, df_traffic_sms)
    print("   cleaning table post-join ...")
    df = clean_join_traffic_sms_to_msisdn_base(df)
    # print("   saving joined table ...")
    # output_path = generate_merge_features_path_ini(step=1)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("   done.")

    print("TRAFFIC_DATA ~~~")
    print("   loading features table ...")
    # df = spark.read.parquet(generate_merge_features_path_ini(step=1))
    # df_traffic_data = spark.read.parquet(path_traffic_data_features)
    df_traffic_data = spark.read.parquet(*agent_table.TABLE_DICT['traffic_data']['features-engineering'])
    print("   joining to msisdn_base ...")
    df = join_traffic_data_to_msisdn_base(df, df_traffic_data)
    print("   cleaning table post-join ...")
    df = clean_join_traffic_data_to_msisdn_base(df)
    # print("   saving joined table ...")
    # output_path = generate_merge_features_path_ini(step=2)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("   done.")

    print("REFILL ~~~")
    print("   loading features table ...")
    # df = spark.read.parquet(generate_merge_features_path_ini(step=2))
    # df_refill = spark.read.parquet(path_refill_features)
    df_refill = spark.read.parquet(*agent_table.TABLE_DICT['refill']['features-engineering'])
    print("   joining to msisdn_base ...")
    df = join_refill_to_msisdn_base(df, df_refill)
    print("   cleaning table post-join ...")
    df = clean_join_refill_to_msisdn_base(df)
    # print("   saving joined table ...")
    # output_path = generate_merge_features_path_ini(step=3)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("   done.")

    print("SERVICE_CLASS ~~~")
    print("   loading features table ...")
    # df = spark.read.parquet(generate_merge_features_path_ini(step=3))
    # df_sc = spark.read.parquet(path_sc_features)
    df_sc = spark.read.parquet(*agent_table.TABLE_DICT['sc_merge']['features-engineering'])
    print("   joining to msisdn_base ...")
    df = join_sc_to_msisdn_base(df, df_sc)
    print("   cleaning table post-join ...")
    df = clean_join_sc_to_msisdn_base(df)
    # print("   saving joined table ...")
    # if "year" not in df.columns:
    #     df = df.withColumn("year", F.year("date"))
    # if "month" not in df.columns:
    #     df = df.withColumn("month", F.month("date"))
    # if "day" not in df.columns:            
    #     df = df.withColumn("day", F.dayofmonth("date"))
    # output_path = generate_merge_features_path_ini(step="final")
    output_path = '{}final'.format(agent_table.GCP_PATH['merge_features']['path'])
    # df.write.format("parquet").mode("overwrite").partitionBy("year", "month", "day").option("path", output_path).save()
    # print("   done.")
    save_partition_parquet_by_date(df,spark,output_path,'date','append')
    print('Merge features saved partition by date into {}'.format(output_path))
    
    print("DONE!")

# LAUNCH ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~    
if __name__ == "__main__":

    spark = create_spark_session("process_OMA")
    
    agent_table = Table_nba_nbo()

    # interval_preproc = 100
    print('merge_features.py launched!')
    main(agent_table)