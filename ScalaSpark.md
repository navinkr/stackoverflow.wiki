
package org.apache.spark.examples

import org.apache.spark._
import org.apache.spark.sql.Row
import org.apache.spark.sql.SQLContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{ IntegerType, DoubleType, StringType, StructField, StructType }

object SparkPiStack {

  def main(args: Array[String]) {
    val conf = new SparkConf().setAppName("app") //.setMaster("SparkPi")

    val sc = new SparkContext(conf)
    val sqlContext = new org.apache.spark.sql.SQLContext(sc)
    import sqlContext.implicits._
    val distData = sc.textFile(" ")

    val cleaned_lines = sc.parallelize(distData.take(2)).map(process_file.process_file_string)
    cleaned_lines.cache()
    val unigram_counts = cleaned_lines.flatMap(Trigram.output_unigrams_row_map_reduce)
    val bigram_counts = cleaned_lines.flatMap(Trigram.output_bigrams_row_map_reduce)
    val trigram_counts = cleaned_lines.flatMap(Trigram.output_trigrams_row_map_reduce)
    val unigram_table = sqlContext.createDataFrame(unigram_counts, unigram_counts_scehema)
    val bigram_table = sqlContext.createDataFrame(bigram_counts, bigram_counts_scehema)
    val trigram_table = sqlContext.createDataFrame(trigram_counts, trigram_counts_scehema)
    unigram_table.registerTempTable("unigram_table")
    bigram_table.registerTempTable("bigram_table")
    trigram_table.registerTempTable("trigram_table")
    

    val unigram_count_table = sqlContext.sql(" SELECT * FROM( " +
      "	SELECT token , sum(uni_count) as uni_count from unigram_table GROUP BY token " +
      "	) " +
      " WHERE uni_count > 3600  ")

    val bigram_count_table = sqlContext.sql("SELECT * FROM( " +
      "		SELECT pair,first(parent) as parent,first(child) as child , sum(bi_count) as bi_count from bigram_table GROUP BY pair , parent, child " +
      " ) " +
      " WHERE bi_count > 3600  ")

    val trigram_count_table = sqlContext.sql(" SELECT * FROM( " +
      " SELECT pair,first(parent) as parent,first(child1) as child1,first(child2) as child2 , sum(tri_count) as tri_count from trigram_table GROUP BY pair , parent, child1, child2 " +
      "		) " +
      "	WHERE tri_count > 3600 ")

    unigram_count_table.registerTempTable("unigram_table")
    bigram_count_table.registerTempTable("bigram_table")
    trigram_count_table.registerTempTable("trigram_table")

    val final_bigrams = sqlContext.sql(
      "		SELECT " +
        " 			a.pair, " +
        "			a.bi_count, " +
        "			a.uni_count,   " +
        "			unigram_table.uni_count as uni_count_2,  " +
        "			(log(a.bi_count) -log(a.uni_count) - log(unigram_table.uni_count)) as score " +
        "		FROM 	( " +
        "				SELECT * FROM bigram_table JOIN unigram_table ON bigram_table.parent = unigram_table.token " +
        "				) as a	 " +
        "		JOIN unigram_table ON a.child = unigram_table.token		 " +
        "		WHERE a.bi_count > 4000 " +
        "		ORDER BY score DESC " +
        "		limit 400000 ").rdd.take(400000)

    val final_trigrams = sqlContext.sql(
      " SELECT " +
        "			pair," +
        "			tri_count," +
        "			(log(tri_count) - log(count1) -log(count2) -log(unigram_table.uni_count)) as score" +
        "		FROM(" +
        "			SELECT" +
        "				pair," +
        "				tri_count," +
        "				count1," +
        "				child1," +
        "				child2," +
        "				unigram_table.uni_count as count2" +
        "			FROM (	" +
        "				SELECT " +
        "				pair," +
        "				child1," +
        "				child2," +
        "				tri_count," +
        "				unigram_table.uni_count as count1 " +
        "				FROM trigram_table JOIN unigram_table ON trigram_table.parent = unigram_table.token" +
        "					) as a	" +
        "			JOIN unigram_table ON a.child1 = unigram_table.token" +
        "					) as b" +
        "		JOIN unigram_table ON b.child2 = unigram_table.token			" +
        "		WHERE tri_count > 3000" +
        "		ORDER BY score DESC" +
        "		limit 300000 ").rdd.take(300000)
    val final_trigrams_Date = new java.util.Date()

    for (row <- final_bigrams) {
      Trigram.BI_GRAM_TOKENS += row.get(0).toString()
    }
    val loop1_Date = new java.util.Date()

    for (row <- final_trigrams) {
      Trigram.TRI_GRAM_TOKENS += row.get(0).toString()
    }
    sc.stop()

  }
}