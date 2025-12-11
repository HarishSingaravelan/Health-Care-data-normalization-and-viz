import os
import shutil
import glob
from pyspark.sql import SparkSession, DataFrame

from pyspark.sql.functions import (
    col,
    to_json,
    explode,
    count,
    round,
    format_number,
    when,
    to_date,
    size,
    monotonically_increasing_id,
)


class DataProcessor:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def save_to_csv(self, df: DataFrame, output_path: str, filename: str) -> None:
        """
        Save DataFrame to a single CSV file.

        :param df: DataFrame to save
        :param output_path: Base directory path
        :param filename: Name of the CSV file
        """
        # Ensure output directory exists
        # os.makedirs(output_path, exist_ok=True)

        # Create full path for the output file
        full_path = os.path.join(output_path, filename)
        print(f"Saving to: {full_path}")  # Debugging output

        # Create a temporary directory in the correct output path
        temp_dir = os.path.join(output_path, "_temp")
        print(f"Temporary directory: {temp_dir}")  # Debugging output

        # Save to temporary directory
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(temp_dir)

        # Find the generated part file
        csv_file = glob.glob(f"{temp_dir}/part-*.csv")[0]

        # Move and rename it to the desired output path
        shutil.move(csv_file, full_path)

        # Clean up - remove the temporary directory
        shutil.rmtree(temp_dir)

    def load_csv_data(self, data_path: str) -> DataFrame:
        """Load data from a given path"""
        return self.spark.read.csv(data_path, header=True, inferSchema=True)

    def CreateDimPatient(self, df: DataFrame) -> DataFrame:
        """
        Create a dimension table for patients.
        """
        # Select relevant columns and drop duplicates
        dim_patient = (
            df.select(
                "patient_id",
                "patient_first_name",
                "patient_last_name",
                "patient_date_of_birth",
                "patient_gender",
                "patient_address_line1",
                "patient_address_line2",
                "patient_city",
                "patient_state",
                "patient_zip",
                "patient_phone",
                "patient_email",
                "visit_datetime",
            )
            .dropDuplicates(["patient_id"])
            .dropna(subset=["patient_id"])
        )

        # Add column patient_status based on visit_datetime
        dim_patient = dim_patient.withColumn(
            "patient_status",
            when(col("visit_datetime") > "2021-12-31", "Active").otherwise("Inactive"),
        )

        # Drop visit_datetime column as it's not needed in the dimension table
        dim_patient = dim_patient.drop("visit_datetime")

        # save the DataFrame to a CSV file
        self.save_to_csv(dim_patient, "../output", "DimPatient.csv")
        # Print the rows of the DataFrame
        print(f"dim_billing rows: {dim_patient.count()}")
        # Print the first few rows of the DataFrame
        print(f"dim_billing Data: {dim_patient.show(5)}")

        return dim_patient

    def CreateDimInsurance(self, df: DataFrame) -> DataFrame:
        """
        Create a dimension table for patients.
        """

        dim_insurance = (
            df.select(
                "insurance_id",
                "patient_id",
                "insurance_payer_name",
                "insurance_policy_number",
                "insurance_group_number",
                "insurance_plan_type",
            )
            .dropDuplicates(["patient_id", "insurance_id"])
            .dropna(subset=["patient_id", "insurance_id"])
        )

        # save the DataFrame to a CSV file
        self.save_to_csv(dim_insurance, "../output", "DimInsurance.csv")
        # Print the rows of the DataFrame
        print(f"dim_insurance rows: {dim_insurance.count()}")
        # Print the first few rows of the DataFrame
        print(f"dim_insurance Data: {dim_insurance.show(5)}")
        return dim_insurance

    def CreateDimBilling(self, df: DataFrame) -> DataFrame:
        """
        Create a dimension table for patients.
        """
        # Select relevant columns and drop duplicates
        dim_billing = (
            df.select(
                "billing_id",
                "insurance_id",
                "billing_total_charge",
                "billing_amount_paid",
                "billing_date",
                "billing_payment_status",
            )
            .dropDuplicates(["billing_id", "insurance_id"])
            .dropna(subset=["billing_id", "insurance_id"])
        )

        # save the DataFrame to a CSV file
        self.save_to_csv(dim_billing, "../output", "DimBilling.csv")
        # Print the rows of the DataFrame
        print(f"dim_billing rows: {dim_billing.count()}")
        # Print the first few rows of the DataFrame
        print(f"dim_billing Data: {dim_billing.show(5)}")
        return dim_billing

    def CreateDimProvider(self, df: DataFrame) -> DataFrame:
        """
        Create a dimension table for patients.
        """
        # Select relevant columns and drop duplicates
        dim_provider = (
            df.select("doctor_name", "doctor_title", "doctor_department")
            .dropDuplicates(["doctor_name", "doctor_title", "doctor_department"])
            .dropna(subset=["doctor_name", "doctor_title"])
            .withColumn("provider_id", monotonically_increasing_id() + 1)
        )

        # Reorder columns to make 'provider_id' the first column
        dim_provider = dim_provider.select(
            "provider_id", "doctor_name", "doctor_title", "doctor_department"
        )
        # save the DataFrame to a CSV file
        self.save_to_csv(dim_provider, "../output", "DimProvider.csv")
        # Print the rows of the DataFrame
        print(f"dim_provider rows: {dim_provider.count()}")
        # Print the first few rows of the DataFrame
        print(f"dim_provider Data: {dim_provider.show(5)}")

        return dim_provider

    def CreateDimLocation(self, df: DataFrame) -> DataFrame:
        """
        Create a dimension table for patients.
        """
        # Select relevant columns and drop duplicates
        dim_location = (
            df.select("clinic_name", "room_number")
            .dropDuplicates(["clinic_name", "room_number"])
            .dropna(subset=["clinic_name", "room_number"])
            .withColumn("location_id", monotonically_increasing_id())
        )

        # Reorder columns to make 'provider_id' the first column
        dim_location = dim_location.select("location_id", "clinic_name", "room_number")

        # save the DataFrame to a CSV file
        self.save_to_csv(dim_location, "../output", "DimLocation.csv")
        # Print the rows of the DataFrame
        print(f"dim_location rows: {dim_location.count()}")
        # Print the first few rows of the DataFrame
        print(f"dim_location Data: {dim_location.show(5)}")

        return dim_location

    def CreatePrimaryDiagnosis(self, df: DataFrame) -> DataFrame:
        """
        Create a dimension table for patients.
        """
        # Select relevant columns and drop duplicates
        dim_primaryDiagnosis = (
            df.select("primary_diagnosis_code", "primary_diagnosis_desc")
            .dropDuplicates(["primary_diagnosis_code", "primary_diagnosis_desc"])
            .dropna(subset=["primary_diagnosis_code", "primary_diagnosis_desc"])
            .withColumn("primary_diagnosis_id", monotonically_increasing_id() + 1)
        )

        # Reorder columns to make 'provider_id' the first column
        dim_primaryDiagnosis = dim_primaryDiagnosis.select(
            "primary_diagnosis_id", "primary_diagnosis_code", "primary_diagnosis_desc"
        )

        # save the DataFrame to a CSV file
        self.save_to_csv(dim_primaryDiagnosis, "../output", "DimPrimaryDiagnosis.csv")

        # Print the rows of the DataFrame
        print(f"dim_primaryDiagnosis rows: {dim_primaryDiagnosis.count()}")
        # Print the first few rows of the DataFrame
        print(f"dim_primaryDiagnosis Data: {dim_primaryDiagnosis.show(5)}")

        return dim_primaryDiagnosis

    def CreateSecondaryDiagnosis(self, df: DataFrame) -> DataFrame:
        """
        Create a dimension table for patients.
        """
        # Select relevant columns and drop duplicates
        dim_secondaryDiagnosis = (
            df.select("secondary_diagnosis_code", "secondary_diagnosis_desc")
            .dropDuplicates(["secondary_diagnosis_code", "secondary_diagnosis_desc"])
            .dropna(subset=["secondary_diagnosis_code", "secondary_diagnosis_desc"])
            .withColumn("secondary_diagnosis_id", monotonically_increasing_id() + 1)
        )

        # Reorder columns to make 'provider_id' the first column
        dim_secondaryDiagnosis = dim_secondaryDiagnosis.select(
            "secondary_diagnosis_id",
            "secondary_diagnosis_code",
            "secondary_diagnosis_desc",
        )

        # save the DataFrame to a CSV file
        self.save_to_csv(
            dim_secondaryDiagnosis, "../output", "DimSecondaryDiagnosis.csv"
        )

        # Print the rows of the DataFrame
        print(f"dim_secondaryDiagnosis rows: {dim_secondaryDiagnosis.count()}")
        # Print the first few rows of the DataFrame
        print(f"dim_secondaryDiagnosis Data: {dim_secondaryDiagnosis.show(5)}")

        return dim_secondaryDiagnosis

    def CreateTreatmentDiagnosis(self, df: DataFrame) -> DataFrame:
        """
        Create a dimension table for patients.
        """
        # Select relevant columns and drop duplicates
        dim_treatment = (
            df.select("treatment_code", "treatment_desc")
            .dropDuplicates(["treatment_code", "treatment_desc"])
            .dropna(subset=["treatment_code", "treatment_desc"])
            .withColumn("treatment_id", monotonically_increasing_id() + 1)
        )

        # Reorder columns to make 'provider_id' the first column
        dim_treatment = dim_treatment.select(
            "treatment_id", "treatment_code", "treatment_desc"
        )

        # save the DataFrame to a CSV file
        self.save_to_csv(dim_treatment, "../output", "DimTreatment.csv")

        # Print the rows of the DataFrame
        print(f"dim_treatment rows: {dim_treatment.count()}")
        # Print the first few rows of the DataFrame
        print(f"dim_treatment Data: {dim_treatment.show(5)}")

        return dim_treatment

    def CreatePrescription(self, df: DataFrame) -> DataFrame:
        """
        Create a dimension table for patients.
        """
        # Reorder columns to make 'provider_id' the first column
        dim_prescripiton = df.select(
            "prescription_id",
            "prescription_drug_name",
            "prescription_dosage",
            "prescription_frequency",
            "prescription_duration_days",
        ).dropna(subset=["prescription_id"])

        # save the DataFrame to a CSV file
        self.save_to_csv(dim_prescripiton, "../output", "DimPrescription.csv")

        # Print the rows of the DataFrame
        print(f"dim_prescripiton rows: {dim_prescripiton.count()}")
        # Print the first few rows of the DataFrame
        print(f"dim_prescripiton Data: {dim_prescripiton.show(5)}")

        return dim_prescripiton

    def CreateLabOrder(self, df: DataFrame) -> DataFrame:
        """
        Create a dimension table for patients.
        """
        # Reorder columns to make 'provider_id' the first column
        dim_labOrder = df.select(
            "lab_order_id",
            "lab_test_code",
            "lab_name",
            "lab_result_value",
            "lab_result_units",
            "lab_result_date",
        ).dropna(subset=["lab_order_id"])

        # save the DataFrame to a CSV file
        self.save_to_csv(dim_labOrder, "../output", "DimLabOrder.csv")

        # Print the rows of the DataFrame
        print(f"dim_labOrder rows: {dim_labOrder.count()}")
        # Print the first few rows of the DataFrame
        print(f"dim_labOrder Data: {dim_labOrder.show(5)}")

        return dim_labOrder

    def CreateFactVisit(self, df: DataFrame) -> DataFrame:
        """
        Create a fact table for visits.
        """
        # Load csv
        dim_primaryDiagnosis_df = self.load_csv_data(
            "../output/DimPrimaryDiagnosis.csv"
        )
        dim_secondaryDiagnosis_df = self.load_csv_data(
            "../output/DimSecondaryDiagnosis.csv"
        )
        dim_treatment_df = self.load_csv_data("../output/DimTreatment.csv")
        dim_location_df = self.load_csv_data("../output/DimLocation.csv")
        dim_provider_df = self.load_csv_data("../output/DimProvider.csv")

        fact_visit = (
            df.join(dim_primaryDiagnosis_df, ["primary_diagnosis_code"], "left")
            .join(dim_secondaryDiagnosis_df, ["secondary_diagnosis_code"], "left")
            .join(dim_treatment_df, ["treatment_code"], "left")
            .join(dim_location_df, ["clinic_name", "room_number"], "left")
            .join(
                dim_provider_df,
                ["doctor_name", "doctor_title", "doctor_department"],
                "left",
            )
            .select(
                col("patient_id"),
                col("insurance_id"),
                col("billing_id"),
                col("provider_id"),
                col("location_id"),
                col("primary_diagnosis_id"),
                col("secondary_diagnosis_id"),
                col("treatment_id"),
                col("prescription_id"),
                col("lab_order_id"),
                col("visit_datetime"),
                col("visit_type"),
            )
        )
        # Add a unique visit_id column
        fact_visit = fact_visit.withColumn(
            "visit_id", monotonically_increasing_id() + 1
        )

        # Reorder columns to make 'visit_id' the first column
        fact_visit = fact_visit.select(
            "visit_id",
            "patient_id",
            "insurance_id",
            "billing_id",
            "provider_id",
            "location_id",
            "primary_diagnosis_id",
            "secondary_diagnosis_id",
            "treatment_id",
            "prescription_id",
            "lab_order_id",
            "visit_datetime",
            "visit_type",
        )

        # save the DataFrame to a CSV file
        self.save_to_csv(fact_visit, "../output", "FactVisit.csv")

        # Print the rows of the DataFrame
        print(f"fact_visit rows: {fact_visit.count()}")
        # Print the first few rows of the DataFrame
        print(f"fact_visit Data: {fact_visit.show(5)}")

        return fact_visit
