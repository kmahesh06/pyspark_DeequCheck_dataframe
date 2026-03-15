pip install pydeequ

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PyDeequ Checks") \
    .config("spark.jars.packages", "com.amazon.deequ:deequ:2.0.3-spark-3.3") \
    .getOrCreate()
	
#Basic VerificationSuite---------------------------------------

from pydeequ.checks import Check, CheckLevel
from pydeequ.verification import VerificationSuite, VerificationResult

data = spark.createDataFrame([
    (1, "Alice",  30, "alice@email.com"),
    (2, "Bob",    25, None),
    (3, None,     -5, "charlie@email.com")
], ["id", "name", "age", "email"])

result = VerificationSuite(spark) \
    .onData(data) \
    .addCheck(
        Check(spark, CheckLevel.Error, "data quality checks")
            .isComplete("id")
            .isUnique("id")
            .isComplete("name")
            .isNonNegative("age")
            .isContainedIn("age", ["18", "65"])
            .hasCompleteness("email", lambda x: x >= 0.8)
            .hasSize(lambda x: x >= 1)
    ).run()

if result.status == "Success":
    print("All checks passed!")
else:
    df = VerificationResult.checkResultsAsDataFrame(spark, result)
    df.show(truncate=False)
	
#Common Check Types------------------------------------
	
Check(spark, CheckLevel.Error, "my checks") \

    # Completeness
    .isComplete("col") \
    .hasCompleteness("col", lambda x: x >= 0.95) \

    # Uniqueness
    .isUnique("col") \
    .isPrimaryKey("col", "col2") \
    .hasUniqueness(["col1", "col2"], lambda x: x > 0.9) \

    # Type / Range
    .isNonNegative("price") \
    .isPositive("quantity") \
    .isContainedIn("status", ["active", "inactive", "pending"]) \
    .satisfies("age BETWEEN 0 AND 120", "valid age") \
    .satisfies("price > 0 AND discount < price", "price logic") \

    # Distribution / Stats
    .hasMin("age", lambda x: x >= 18.0) \
    .hasMax("age", lambda x: x <= 100.0) \
    .hasMean("score", lambda x: x >= 70.0) \
    .hasStandardDeviation("score", lambda x: x <= 15.0) \

    # Pattern matching
    .hasPattern("email", r"[a-zA-Z0-9+_.-]+@[a-zA-Z0-9.-]+") \
    .hasPattern("phone", r"^\+?[1-9]\d{9,14}$")
	
#Column-Level Analyzers------------------------------

from pydeequ.analyzers import (
    AnalysisRunner, Size, Completeness, ApproxCountDistinct,
    Mean, Minimum, Maximum, StandardDeviation, Uniqueness, Correlation
)
from pydeequ.analyzers import AnalyzerContext

analysis_result = AnalysisRunner(spark) \
    .onData(data) \
    .addAnalyzer(Size()) \
    .addAnalyzer(Completeness("name")) \
    .addAnalyzer(ApproxCountDistinct("id")) \
    .addAnalyzer(Mean("age")) \
    .addAnalyzer(Minimum("age")) \
    .addAnalyzer(Maximum("age")) \
    .addAnalyzer(StandardDeviation("age")) \
    .addAnalyzer(Uniqueness(["id"])) \
    .addAnalyzer(Correlation("age", "score")) \
    .run()

AnalyzerContext.successMetricsAsDataFrame(spark, analysis_result).show(truncate=False)

#Constraint Suggestions (auto-profiling)-------------------

from pydeequ.suggestions import ConstraintSuggestionRunner, DEFAULT

suggestion_result = ConstraintSuggestionRunner(spark) \
    .onData(data) \
    .addConstraintRules(DEFAULT) \
    .run()

# Print suggested PyDeequ code
for col, suggestions in suggestion_result["constraint_suggestions"].items():
    print(f"\n--- Column: {col} ---")
    for s in suggestions:
        print(s["code_for_constraint"])
		

#Metrics Repository (persist over time)---------------------

from pydeequ.repository import FileSystemMetricsRepository, ResultKey
import time

repo = FileSystemMetricsRepository(spark, "/data/quality/metrics")
key  = ResultKey(spark, current_milli_time=int(time.time() * 1000),
                 tags={"dataset": "orders"})

VerificationSuite(spark) \
    .onData(data) \
    .useRepository(repo) \
    .saveOrAppendResult(key) \
    .addCheck(
        Check(spark, CheckLevel.Error, "checks")
            .isComplete("id")
            .isNonNegative("age")
    ).run()

# Load historical results
repo.load() \
    .after(ResultKey(spark, 0)) \
    .getSuccessMetricsAsDataFrame() \
    .show()
	

#Incremental Validation with StateProviders----------------------------

from pydeequ.analyzers import AnalysisRunner, Mean, Size
from pydeequ.states import InMemoryStateProvider

state_provider = InMemoryStateProvider()

# Partition 1
AnalysisRunner(spark) \
    .onData(partition1) \
    .addAnalyzer(Size()) \
    .addAnalyzer(Mean("age")) \
    .saveStatesWith(state_provider) \
    .run()

# Partition 2 — merges with partition 1 state
AnalysisRunner(spark) \
    .onData(partition2) \
    .addAnalyzer(Size()) \
    .addAnalyzer(Mean("age")) \
    .aggregateWith(state_provider) \
    .run()
	

#Result Output Patterns----------------------------------------------

from pydeequ.verification import VerificationResult

result = VerificationSuite(spark).onData(df).addCheck(my_check).run()

# As DataFrame
VerificationResult.checkResultsAsDataFrame(spark, result).show(truncate=False)

# As JSON
VerificationResult.checkResultsAsJson(result)

# Filter only failures
VerificationResult \
    .checkResultsAsDataFrame(spark, result) \
    .filter("check_status != 'Success'") \
    .show(truncate=False)

# Fail pipeline on errors
assert result.status == "Success", "Data quality checks failed!"

