from common.utils import *
from datetime import timedelta
from common.hardcoded import LabelAttributes
from common.hardcoded import FeatureExtraction
from entities.feature_store import FeatureStore as FeatureStoreEntity

class Label:
    """
    Class for creating labels for churn prediction.

    Args:
        - msisdn_base_raw (DataFrame): The raw extraction DataFrame containing customer data.
        - entity (FeatureStoreEntity, optional): The entity for the Feature Store (default is FeatureStoreEntity).

    Attributes:
        - entity (FeatureStoreEntity): The entity for the Feature Store.
        - stage_type (str): The stage type, 'label'.
        - raw_extraction (DataFrame): The raw extraction DataFrame.

    Methods:
        - __clean_msisdn_early_SUSP_S03(df): Clean MSISDNs with early SUSP S03 status from the DataFrame.
        - __features_previous_next_bill_date(df): Add columns for previous and next billing dates.
        - __partition_date(df): Add columns for year, month, and day based on the date_column.
        - __features_days_till_next_SUSP_S03(df): Add features related to days till next SUSP S03 status.
        - __create_Label_column(df): Create the label column for churn prediction.
        - __filter_out_dates_training(df): Filter out dates for training.
        - __create_Label_df(df): Create the label DataFrame with churn labels.
        - resil_in_list(status_list): Check if 'Résiliation' is in the status list.
        - filter_eligible_msisdns(df_label, raw_extraction): Filter out non-churners with 'Résiliation' status from raw extraction.
        - execute(feature_store): Execute the label creation process on the feature store data.

    """
    
    def __init__(self, msisdn_base_raw, entity=FeatureStoreEntity()):
        self.entity = entity
        self.stage_type = 'label'
        self.raw_extraction = msisdn_base_raw

    def __clean_msisdn_early_SUSP_S03(self, df):
        MSISDN_SUSP_S03_less_79 = (
            df.filter((F.col(LabelAttributes.temp_days_till_next_susp_s03_from_prev_bill_active)<79) & 
            (~F.col(LabelAttributes.temp_days_till_next_susp_s03_from_prev_bill_active).isNull()))
            .select(F.col(FeatureExtraction.col_MSISDN))
        ).withColumn('fltr', F.lit(1))
        df = df.join(MSISDN_SUSP_S03_less_79, on=FeatureExtraction.col_MSISDN, how='left_anti').drop('fltr')
        return df

    def __features_previous_next_bill_date(self,df):
        
        df = (
            df.withColumn(
                LabelAttributes.temp_date_prev,
                F.add_months(F.col(LabelAttributes.date), -1))
            .withColumn(
                LabelAttributes.temp_year_prev,
                F.year(F.col(LabelAttributes.temp_date_prev)))
            .withColumn(
                LabelAttributes.temp_month_prev,
                F.month(F.col(LabelAttributes.temp_date_prev)))
            .withColumn(
                LabelAttributes.temp_date_next,
                F.add_months(F.col(LabelAttributes.date), 1))
            .withColumn(
                LabelAttributes.temp_year_next,
                F.year(F.col(LabelAttributes.temp_date_next)))
            .withColumn(
                LabelAttributes.temp_month_next,
                F.month(F.col(LabelAttributes.temp_date_next)))
            .withColumn(
                LabelAttributes.temp_prev_bill_date,
                F.when((F.col(LabelAttributes.bill)==18) & (F.col(LabelAttributes.day)<18),
                    F.to_date(F.concat_ws("-", *LabelAttributes.cols_next_bill_2).cast(
                        LabelAttributes.date), "yyyy-MM-dd"))
                .otherwise(F.to_date(F.concat_ws("-", *LabelAttributes.cols_next_bill_1).cast(
                    LabelAttributes.date), "yyyy-MM-dd")))
            .withColumn(
                LabelAttributes.temp_next_bill_date,
                F.when((F.col(LabelAttributes.bill)==18) & (F.col(LabelAttributes.day)<18),
                    F.to_date(F.concat_ws("-", *LabelAttributes.cols_next_bill_1).cast(
                        LabelAttributes.date), "yyyy-MM-dd"))
                .otherwise(F.to_date(F.concat_ws("-", *LabelAttributes.cols_next_bill_3).cast(
                    LabelAttributes.date), "yyyy-MM-dd")))
            .withColumn(
                LabelAttributes.temp_days_till_next_bill_date,
                F.datediff(F.col(LabelAttributes.temp_next_bill_date), F.col(
                    LabelAttributes.date)))
        )
        
        return df
    def __partition_date(self,df):
        """
        - Add columns day, month, and year using date_column as self.entity.date.

        - This method adds day, month, and year columns to the input DataFrame using the date_column
        - specified as self.entity.date.

        Args:
            - df (pyspark.sql.DataFrame): Input DataFrame containing the necessary columns.

        Returns:
            - pyspark.sql.DataFrame: DataFrame with added day, month, and year columns.
        """
        # create dates columns to parition the storage based on them
        if "year" not in df.columns:
            df = df.withColumn("year", F.year(F.col(self.entity.date)))
        if "month" not in df.columns:
            df = df.withColumn("month", F.month(F.col(self.entity.date)))
        if "day" not in df.columns:            
            df = df.withColumn("day", F.dayofmonth(F.col(self.entity.date)))
        
        return df
    
    def __features_days_till_next_SUSP_S03(self ,df):
        """
        Calculate features related to the days until the next suspension (SUSP_S03).

        This method calculates various features related to the days until the next suspension
        (SUSP_S03) for each MSISDN in the DataFrame.

        Args:
            - df (pyspark.sql.DataFrame): Input DataFrame containing the necessary columns.

        Returns:
            - pyspark.sql.DataFrame: DataFrame with additional columns representing the calculated features.
        """
    
        w = Utils.w_unbounded_following(FeatureExtraction.col_MSISDN, FeatureExtraction.col_DATE)
        w_status_1 = Window.partitionBy(FeatureExtraction.col_MSISDN).orderBy('date')
        w_status_2 = Window.partitionBy(FeatureExtraction.col_MSISDN, 'group')
        df = (
            df.withColumn("lag", F.when(F.lag(LabelAttributes.status).over(w_status_1) != F.col(LabelAttributes.status), F.lit(1)).otherwise(F.lit(0)))
              .withColumn("group", F.sum("lag").over(w_status_1))
              .withColumn(LabelAttributes.temp_is_resil, F.last(F.lead(LabelAttributes.status).over(w_status_1)).over(w_status_2))
              .drop("lag", "group")
            .withColumn(
                LabelAttributes.temp_is_resil,
                F.col(LabelAttributes.temp_is_resil) == LabelAttributes.resil
            ).withColumn(
                LabelAttributes.temp_is_active,
                F.when(F.col(LabelAttributes.status).isin(LabelAttributes.status_vals), 1).otherwise(0))
            .withColumn(
                LabelAttributes.temp_is_susp_s03,
                F.when((F.col(LabelAttributes.status) == LabelAttributes.susp_s03) &
                       (F.col(LabelAttributes.streak_counter) == 1) &
                       (F.col(LabelAttributes.temp_is_resil) == 1)
                       &(F.col('IS_SUSP_S03_04') == 1)
                       , 1).otherwise(0))
            .withColumn(
                LabelAttributes.temp_date_susp_s03,
                F.when(F.col(LabelAttributes.temp_is_susp_s03)==1, F.col(LabelAttributes.date)))
            .withColumn(
                LabelAttributes.temp_next_susp_s03_date,
                F.first(F.col(LabelAttributes.temp_date_susp_s03), ignorenulls=True).over(w))
            .withColumn(
                LabelAttributes.temp_days_till_next_susp_s03_from_prev_bill_active,
                F.when((F.col(LabelAttributes.temp_is_active)==1),
                    F.datediff(F.col(LabelAttributes.temp_next_susp_s03_date), F.col(
                        LabelAttributes.temp_prev_bill_date))))
            .withColumn(
                LabelAttributes.temp_days_till_next_susp_s03_from_next_bill_active,
                F.when((F.col(LabelAttributes.temp_is_active)==1),
                    F.datediff(F.col(LabelAttributes.temp_next_susp_s03_date), 
                    F.col(LabelAttributes.temp_next_bill_date))))
        )
        
        return df

    def __create_Label_column(self, df):

        df = df.filter((F.col(LabelAttributes.temp_is_active)==1) &
                        (F.col(LabelAttributes.temp_days_till_next_bill_date)==LabelAttributes.days_till_next_bill_date))

        df = (
            df.withColumn(
                LabelAttributes.label_susp_s03,
                F.when((F.col(LabelAttributes.temp_days_till_next_susp_s03_from_next_bill_active)>=
                        LabelAttributes.min_days_till_S03) &
                        (F.col(LabelAttributes.temp_days_till_next_susp_s03_from_next_bill_active)<=
                        LabelAttributes.max_days_till_S03), 1)
                .otherwise(
                    F.when((F.col(LabelAttributes.temp_days_till_next_susp_s03_from_next_bill_active).isNull()), 0)))
        )

        print("Filtering out rows where label_SUSP_S03 is null ...")
        df = df.filter((F.col(LabelAttributes.label_susp_s03)==0)|
        (F.col(LabelAttributes.label_susp_s03)==1))

        print("Filtering out rows where customer has a tenure of less than 90 days ...")
        df = df.filter(F.col(LabelAttributes.tenure)>90)

        return df

    def __filter_out_dates_training(self, df):

        earliest_date = (
            df.select(F.min(LabelAttributes.date)).rdd.flatMap(lambda x: x).collect()[0] +
            timedelta(days=LabelAttributes.days_to_drop_beginning)
        )
        mindate = df.select(F.min(LabelAttributes.date)).rdd.flatMap(lambda x: x).collect()[0]
        print("Min date :", mindate)
        latest_date = (
            df.select(F.max(LabelAttributes.date)).rdd.flatMap(lambda x: x).collect()[0] - 
            timedelta(days=LabelAttributes.days_to_drop_end)
        )
        maxdate = df.select(F.max(LabelAttributes.date)).rdd.flatMap(lambda x: x).collect()[0]
        print("Max date :", maxdate)


        print('earliest_date :',earliest_date)
        print('latest_date :',latest_date)
        
        #df = df.filter(F.col(LabelAttributes.date)>earliest_date)
        #df = df.filter(F.col(LabelAttributes.date)<latest_date)

        print("Dropping temporary columns ...")
        initial_cols_to_drop = FeatureExtraction.cols_to_drop_training
        df = Utils.drop_temp_cols(df, initial_cols_to_drop)
        
        return df

    def __create_Label_df(self,df):
        print("Creating features related to previous/next billing date (PREV_BILL_DATE / NEXT_BILL_DATE / DAYS_TILL_NEXT_BILL_DATE)...")
        df = self.__partition_date(df)
        print('__create_Label_df     1:')
        df.persist()
        print('__create_Label_df 1:',df.count())    
        df.unpersist()

        df = self.__features_previous_next_bill_date(df)
        print('__create_Label_df 2:')
        df.persist()
        print('__create_Label_df 2:',df.count())  
        df.unpersist()

        df = self.__features_days_till_next_SUSP_S03(df)
        print('__create_Label_df 3:')
        df.persist()
        print('__create_Label_df 3:',df.count())    
        df.unpersist()

        df = self.__clean_msisdn_early_SUSP_S03(df)
        print('__create_Label_df 4:')
        df.persist()
        print('__create_Label_df 4:',df.count())     
        df.unpersist()

        df = self.__create_Label_column(df)
        print('__create_Label_df 5:')
        df.persist()
        print('__create_Label_df 5:',df.count())     
        df.unpersist()

        df = self.__filter_out_dates_training(df)
        print('__create_Label_df 6:')
        df.persist()
        print('__create_Label_df 6:',df.count())  
        df.unpersist()

        return df

    @staticmethod
    def resil_in_list(status_list):
        #return any( 'RÃ©siliation' in status for status in status_list)
        return any('silia' in status.lower() for status in status_list)

    def filter_eligible_msisdns(self, df_label, raw_extraction):

        # filtered_raw_churners = raw_extraction.join(df_label, how='left_anti', on='msisdn') TODO to delete
        non_churners = df_label.filter(F.col(LabelAttributes.label_susp_s03)==0)
        
        non_churners.persist()
        
        print('=======================non_churners',non_churners.count() )
        non_churners.unpersist()
        filtered_raw_churners = raw_extraction.join(non_churners, how='inner', on='msisdn')
        filtered_raw_churners.persist()
        print('======================= ',filtered_raw_churners.count() )
        # Group by 'msisdn' and 'status', then count occurrences
        status_counts_df = filtered_raw_churners.groupBy('status').count()
        print('===status_counts_df')
        # Ajouter un ordre décroissant par le nombre
        status_counts_df = status_counts_df.orderBy(F.desc('count'))
        
        print('===status_counts_df')
        status_counts_df.show()
        
        print('=== status_counts_df')
        status_counts_df.show(n=0, truncate=False)
        print('===status_counts_df')
        status_counts_df.unpersist()
        # Show or process the result as needed
        status_counts_df.show()
        filtered_raw_churners.unpersist()
        grouped_df = filtered_raw_churners.groupBy('msisdn')
      
        
        non_churners_with_resil_udf = udf(Label.resil_in_list, BooleanType())
        
        
        agg_df = grouped_df.agg(non_churners_with_resil_udf(F.collect_list('status')).alias('resil'))
        agg_df.persist()
        print('======================= agg_df',agg_df.count() )
        agg_df.unpersist()
        non_churners_with_resil = agg_df.filter(F.col('resil')).select('msisdn')
        
        non_churners_with_resil.persist()
        
        print('=======================non_churners_with_resil',non_churners_with_resil.count())
        non_churners_with_resil.unpersist()
        return non_churners_with_resil

    def execute(self,feature_store):
        """
        Execute the label creation process.

        This method executes the label creation process for the given feature store DataFrame,
        which involves creating features related to the days until the next suspension (SUSP_S03),
        filtering out ineligible MSISDNs, and returning the resulting labeled DataFrame.

        Args:
            - feature_store (pyspark.sql.DataFrame): Input DataFrame containing the feature store data.

        Returns:
            - pyspark.sql.DataFrame: DataFrame containing the labeled data with the following columns:
                - msisdn: The unique identifier of the subscriber (MSISDN).
                - date: The date of the observation.
                - label_susp_s03: The label indicating whether the MSISDN will be suspended (1) or not (0).
        """
        
        df_label = self.__create_Label_df(feature_store).select(self.entity.msisdn, self.entity.date, LabelAttributes.label_susp_s03)
        
        df_label.persist()
        df_label.count()
        print('DF_label show 1:   df_label')
        df_label.unpersist()
        non_eligible_msisdns = self.filter_eligible_msisdns(df_label, self.raw_extraction)
        
        non_eligible_msisdns.persist()
        
        print('non_eligible_msisdns show:',non_eligible_msisdns.count() )
        non_eligible_msisdns.unpersist()
        df_label = df_label.join(non_eligible_msisdns, on='msisdn', how='left_anti')
        
        df_label.persist()
        
        print(' join non_eligible_msisdns show:',df_label.count())
        df_label.unpersist()
        return df_label
