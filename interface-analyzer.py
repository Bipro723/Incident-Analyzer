# Import necessary modules
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, split, regexp_extract, regexp_replace,
    when, count, size, to_date, to_timestamp,
    lit, lower, coalesce
)
from pyspark.sql.types import StringType
from functools import reduce
from delta.tables import DeltaTable
import os, re
from datetime import datetime

# Helper to find 'regards'
def find_regards_rows(df):
    """Print rows containing 'regards' in any string column."""
    print("Searching for 'regards' in string columns...")
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    if not string_cols:
        print("-> No string columns to search.")
        return
    predicate = reduce(
        lambda a, b: a | b,
        [lower(col(c)).contains("regards") for c in string_cols]
    )
    matches = df.filter(predicate)
    cnt = matches.count()
    if cnt:
        print(f"-> Found {cnt} rows containing 'regards':")
        matches.show(truncate=False)
    else:
        print("-> No 'regards' found.")

# Main analyzer class
class InterfaceAnalyzer:
    def __init__(self, incident_path, interface_path, schedule_path):
        """Initialize Spark session and load tables."""
        print("Initializing InterfaceAnalyzer...")
        self.spark = SparkSession.builder.getOrCreate()
        self.COUNTRIES = ['USA', 'CAN']

        print(f"Loading incident data from {incident_path}...")
        self.df = self._load_incident_data(incident_path)
        print(f"-> Incident rows: {self.df.count()}")

        # Global deduplication step
        print("Dropping duplicates on incident_number globally…")
        before = self.df.count()
        self.df = (
            self.df
              .dropDuplicates()
              .dropDuplicates(['incident_number'])
        )
        after = self.df.count()
        print(f"-> {before} -> {after} after deduping incident_number on full DataFrame.")

        print(f"Loading interface metadata from {interface_path}...")
        self.interface_data = self.spark.table(interface_path)

        print(f"Loading schedule data from {schedule_path}...")
        self.schedule_data = self.spark.table(schedule_path)
        print(f"-> Schedule rows: {self.schedule_data.count()}")

    def _load_incident_data(self, path):
        """Load incidents from CSV folder (latest file) or from Spark table."""
        if path.startswith("/Volumes/"):
            print("Detected Volume CSV path — locating latest file...")

            # Regex to match file names like incident_YYYYMMDDHHMMSS.csv
            pattern = re.compile(r"incident_(\d{8})\d{6}\.csv$")
            folder = path

            all_files = [f for f in os.listdir(folder) if f.startswith("incident_") and f.endswith(".csv")]
            if not all_files:
                raise FileNotFoundError(f"No incident CSV files found in {folder}")

            # Extract unique dates (YYYYMMDD)
            date_to_file = {}
            for f in all_files:
                match = pattern.match(f)
                if match:
                    date_str = match.group(1)  # Extract YYYYMMDD
                    # Keep only one file per date, latest by modification time
                    full_path = os.path.join(folder, f)
                    if date_str not in date_to_file or os.path.getmtime(full_path) > os.path.getmtime(date_to_file[date_str]):
                        date_to_file[date_str] = full_path

            # Pick the file with the latest date
            latest_date = max(date_to_file.keys())
            latest_file = date_to_file[latest_date]
            print(f"-> Latest incident file selected: {latest_file}")

            df = (
                self.spark.read
                .option("header", True)
                .csv(latest_file)
            )
        else:
            print("Detected Spark table path — reading via spark.table...")
            df = self.spark.table(path)

        # Parse sys_tags if present
        if 'sys_tags' in df.columns:
            print("Parsing 'sys_tags' into keywords...")
            df = df.withColumn('keywords', split('sys_tags', ','))
            df = df.withColumn(
                'incid_kywrd_1_nm',
                when(size('keywords') > 0,
                     regexp_extract(col('keywords')[0], r':(.+)$', 1))
                .otherwise(lit(''))
            ).withColumn(
                'incid_kywrd_2_nm',
                when(size('keywords') > 1,
                     regexp_extract(col('keywords')[1], r':(.+)$', 1))
                .otherwise(lit(''))
            )

        # Rename standard columns
        rename_map = {
            'description': 'incident_description',
            'number': 'incident_number',
            'opened_at': 'incident_open_time',
            'close_notes': 'solution'
        }
        for old, new in rename_map.items():
            if old in df.columns:
                print(f"Renaming {old} to {new}...")
                df = df.withColumnRenamed(old, new)

        # Derive open_date
        if 'incident_open_time' in df.columns:
            print("Deriving open_date and casting incident_open_time to string...")
            df = df.withColumn(
                'open_date',
                coalesce(
                    to_date(to_timestamp('incident_open_time', 'yyyy-MM-dd HH:mm:ss')),
                    to_date(to_timestamp('incident_open_time', 'M/d/yyyy h:mm a')),
                    to_date(to_timestamp('incident_open_time', 'M/d/yyyy H:mm'))
                )
            ).withColumn(
                'incident_open_time',
                col('incident_open_time').cast(StringType())
            )

        return df

    def clean_incident_descriptions(self):
        """Extract interface IDs via regex and trim."""
        print("Cleaning incident descriptions...")
        before = self.df.select('incident_description').distinct().count()
        print(f"-> Unique descriptions before: {before}")
        self.df = self.df.withColumn(
            'incident_description',
            regexp_extract(
                col('incident_description'),
                r'(?<!GCF |GIF )Interface I[dD]\s*:\s*(\S+)',
                1
            )
        ).withColumn(
            'incident_description',
            regexp_replace(col('incident_description'), r'[.,\s]+$', '')
        )
        after = self.df.select('incident_description').distinct().count()
        print(f"-> Unique descriptions after: {after}")

    def filter_by_country(self):
        """Keep only incidents in USA or CAN."""
        print("Filtering by valid countries...")
        temp = self.df.withColumnRenamed('incident_description', 'temp_id')
        joined = temp.join(
            self.interface_data.select('INTERFACE_ID', 'COUNTRY_CD'),
            temp.temp_id == col('INTERFACE_ID'),
            'left'
        )
        self.df = (
            joined.filter(col('COUNTRY_CD').isin(self.COUNTRIES))
                  .drop('COUNTRY_CD', 'INTERFACE_ID')
                  .withColumnRenamed('temp_id', 'incident_description')
        )
        print(f"-> Rows after country filter: {self.df.count()}")

    def update_keywords(self):
        """Apply business rules to update keywords."""
        print("Updating keywords based on business rules...")
        rules = [
            ('Late File', ('Freshness', None)),
            ('Late Payroll Exit', ('Freshness', 'Bad/Missing Trigger')),
            ('Data Quality', (None, 'Upstream File Quality Issue')),
            ('Vendor File Issue', (None, 'Upstream File Quality Issue')),
            ('Recon Issue', ('Quality', 'Duplicate GMIN Issue')),
            ('No File Received', ('Freshness', None)),
            ('No File Expected', ('Freshness', None))
        ]
        df = self.df
        for old, (n1, n2) in rules:
            print(f"-> Rule: {old} -> {n1}, {n2}")
            if n1:
                df = df.withColumn(
                    'incid_kywrd_1_nm',
                    when(col('incid_kywrd_2_nm') == old, n1).otherwise(col('incid_kywrd_1_nm'))
                )
            if n2:
                df = df.withColumn(
                    'incid_kywrd_2_nm',
                    when(col('incid_kywrd_2_nm') == old, n2).otherwise(col('incid_kywrd_2_nm'))
                )
        self.df = df
        print("-> Keywords updated.")

    def generate_reports(self):
        """Write incident_detail and vendor reports."""
        print("Preparing incident detail report...")
        detail = (
            self.df.withColumnRenamed('incident_description', 'interface_id')
                   .drop('parent', 'keywords', 'sys_tags')
        )
        # Ensure open_date exists
        if 'open_date' not in detail.columns:
            print("Deriving open_date for report...")
            detail = detail.withColumn(
                'open_date',
                coalesce(
                    to_date(to_timestamp('incident_open_time', 'yyyy-MM-dd HH:mm:ss')),
                    to_date(to_timestamp('incident_open_time', 'M/d/yyyy h:mm a')),
                    to_date(to_timestamp('incident_open_time', 'M/d/yyyy H:mm'))
                )
            )
        detail = detail.withColumn(
            'incident_open_time',
            col('incident_open_time').cast(StringType())
        )
        before = detail.count()
        detail = detail.dropDuplicates()
        detail = detail.dropDuplicates(['incident_number'])
        after = detail.count()
        print(f"-> {before} -> {after} after removing exact-row and incident_number duplicates.")
        print("Appending to dob_incidentdetail...")
        detail.write.format('delta') \
              .mode('append') \
              .option('mergeSchema', 'true') \
              .saveAsTable('payroll_services_prod.silver_payroll_services_gbl.dob_incidentdetail')
        print("-> Incident detail append complete.")

        print("Preparing vendor report...")
        uniq = self.interface_data.select('INTERFACE_ID').distinct()
        fails = detail.groupBy('interface_id').count() \
                     .withColumnRenamed('interface_id', 'INTERFACE_ID') \
                     .withColumnRenamed('count', 'number_of_fails')
        sched = self.schedule_data.groupBy('INTERFACE_ID').count() \
                      .withColumnRenamed('count', 'scheduled_runs')
        report = (
            uniq.join(fails, 'INTERFACE_ID', 'left')
                .na.fill({'number_of_fails': 0})
                .join(sched, 'INTERFACE_ID', 'left')
                .na.fill({'scheduled_runs': 0})
                .join(
                    self.interface_data.select('INTERFACE_ID', 'SOURCE_SYSTEM'),
                    'INTERFACE_ID', 'left'
                )
        )
        report = report.withColumn('total_runs', col('number_of_fails') + col('scheduled_runs'))
        report = report.withColumn(
            'success_rate',
            when(col('total_runs') > 0,
                 (col('total_runs') - col('number_of_fails')) / col('total_runs'))
            .otherwise(lit(1.0))
        )
        report = report.withColumnRenamed('SOURCE_SYSTEM', 'vendor')
        report = report.select('INTERFACE_ID', 'vendor', 'number_of_fails', 'scheduled_runs', 'total_runs', 'success_rate')
        print("Overwriting dob_vendordata...")
        report.write.format('delta') \
              .mode('overwrite') \
              .option('overwriteSchema', 'true') \
              .saveAsTable('payroll_services_prod.silver_payroll_services_gbl.dob_vendordata')
        print("-> Vendor report overwrite complete.")

# Execute analysis in sequence
analyzer = InterfaceAnalyzer(
    '/Volumes/a1000781_p02_musea2_dbx_main/tka1000922/tka1000922_volume/Payroll/',
    'gmdataassets.dl_edge_base_payrlods_145097_base_payrlszp_ctrl.ctrl_interface',
    'gmdataassets.dl_edge_base_payrlods_145097_base_payrlszp_ctrl.ctrl_interface_schedule'
)

analyzer.clean_incident_descriptions()
find_regards_rows(analyzer.df)
analyzer.update_keywords()
analyzer.generate_reports()
