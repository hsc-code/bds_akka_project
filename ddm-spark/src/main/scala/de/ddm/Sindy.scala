package de.ddm

import org.apache.spark.sql.{Dataset, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StringType

import java.io.{BufferedWriter, File, FileWriter}

object Sindy {

  private def readData(input: String, spark: SparkSession): Dataset[Row] = {
    spark
      .read
      .option("inferSchema", "false")
      .option("header", "true")
      .option("quote", "\"")
      .option("delimiter", ";")
      .csv(input)
  }

  def discoverINDs(inputs: List[String], spark: SparkSession): Unit = {
    import spark.implicits._

    // Step 1: Read all CSV files and create a unified dataset
    // For each file, extract table name and explode columns to create (table, column, value) tuples
    val columnValuePairs = inputs.flatMap { inputPath =>
      val df = readData(inputPath, spark)
      val tableName = new File(inputPath).getName.replace(".csv", "")
      
      // Get all column names and create a structure with table, column, and value
      val columns = df.columns
      
      // For each column, create (table, column, value) tuples
      columns.map { colName =>
        df
          .select(
            lit(tableName).as("table"),
            lit(colName).as("column"),
            col(colName).cast(StringType).as("value")
          )
          .filter(col("value").isNotNull)
      }
    }.reduce(_.union(_)) // Union all tables into one dataset

    // Step 2: Group by (table, column) and collect distinct values using collect_set
    val columnSets = columnValuePairs
      .groupBy("table", "column")
      .agg(collect_set("value").as("value_set"))
      .withColumn("table_column", concat(col("table"), lit("."), col("column")))
      .select("table_column", "value_set")
      .cache()

    // Step 3: Create all pairs of columns using cross join
    // This includes both within-table and cross-table pairs
    val columnPairs = columnSets.alias("left")
      .crossJoin(columnSets.alias("right"))
      .filter(col("left.table_column") =!= col("right.table_column"))
      .select(
        col("left.table_column").as("colA"),
        col("left.value_set").as("setA"),
        col("right.table_column").as("colB"),
        col("right.value_set").as("setB")
      )

    // Step 4: Check if setA is a subset of setB
    // We use array_intersect to find common elements between the two sets
    // If the intersection size equals setA size, then setA is a subset of setB
    val inds = columnPairs
      .withColumn("intersection", array_intersect(col("setA"), col("setB")))
      .withColumn("isSubset", size(col("intersection")) === size(col("setA")))
      .filter(col("isSubset") === true)
      .select("colA", "colB")
      .distinct()
      .as[(String, String)]

    // Step 5: Output the results
    createOutput(inds)
  }

  private def createOutput(dataset: Dataset[(String, String)]): Unit = {
    // Collect, stringify and sort INDs
    val inds = dataset.collect().map(ind => ind._1 + " c " + ind._2).sorted

    // Print results to the console
    inds.foreach(println(_))

    // Write results into a result file
    val writer = new BufferedWriter(new FileWriter(new File("result.txt")))
    inds.foreach(s => writer.write(s + "\r\n"))
    writer.close()
  }
}
