from pyspark.sql import SparkSession, DataFrame
from data_processor import DataProcessor


def create_spark_session(app_name: str = "patientDB") -> SparkSession:
    """Create a Spark session with the necessary configurations."""
    return SparkSession.builder.appName(app_name).getOrCreate()


def main():
    spark = create_spark_session()
    data_processor = DataProcessor(spark)

    try:
        health_df = data_processor.load_csv_data(
            "../data/dataset_9/legacy_healthcare_data.csv"
        )

        data_processor.CreateDimPatient(health_df)

        data_processor.CreateDimInsurance(health_df)

        data_processor.CreateDimBilling(health_df)

        data_processor.CreateDimProvider(health_df)

        data_processor.CreateDimLocation(health_df)

        data_processor.CreatePrimaryDiagnosis(health_df)

        data_processor.CreateSecondaryDiagnosis(health_df)

        data_processor.CreateTreatmentDiagnosis(health_df)

        data_processor.CreatePrescription(health_df)

        data_processor.CreateLabOrder(health_df)

        data_processor.CreateFactVisit(health_df)

    except Exception as e:
        print(f"⚠️  Warning:  {str(e)}")

    finally:
        print("\nCleaning up...")
        spark.stop()


if __name__ == "__main__":
    main()
