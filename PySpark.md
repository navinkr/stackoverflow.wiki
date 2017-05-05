    cleaned_lines = sc.parallelize(rdd.take(2)).map(get_file_location).flatMap(process_file)
    cleaned_lines.cache()
    unigram_counts = cleaned_lines.flatMap(output_unigrams)
    bigram_counts = cleaned_lines.flatMap(output_bigrams)
    trigram_counts = cleaned_lines.flatMap(output_trigrams)

    unigram_table = sqlContext.createDataFrame(unigram_counts, ['token', 'uni_count'])
    bigram_table = sqlContext.createDataFrame(bigram_counts, ['pair', 'parent','child','bi_count'])
    trigram_table = sqlContext.createDataFrame(trigram_counts, ['pair', 'parent','child1','child2','tri_count'])

    unigram_table.registerTempTable('unigram_table')
    bigram_table.registerTempTable('bigram_table')
    trigram_table.registerTempTable('trigram_table')

    unigram_count_table = sqlContext.sql('''SELECT * FROM(
														SELECT 
    token , sum(uni_count) as uni_count from unigram_table GROUP BY token	
													)
										WHERE uni_count > 3600																		
									 ''')

    bigram_count_table = sqlContext.sql('''SELECT * FROM(
														SELECT 
    pair,first(parent) as parent,first(child) as child , sum(bi_count) as bi_count from bigram_table GROUP BY pair , 
    parent, child	
													)
										WHERE bi_count > 3600																		
									 ''')

    trigram_count_table = sqlContext.sql('''SELECT * FROM(
														SELECT 
    pair,first(parent) as parent,first(child1) as child1,first(child2) as child2 , sum(tri_count) as tri_count from 
    trigram_table GROUP BY pair , parent, child1, child2	
													)
										WHERE tri_count > 3600																		
									 ''')


    unigram_count_table.registerTempTable('unigram_table')
    bigram_count_table.registerTempTable('bigram_table')
    trigram_count_table.registerTempTable('trigram_table')


    final_bigrams =  sqlContext.sql(
		
		'''
		SELECT 
			a.pair,
			a.bi_count,
			a.uni_count, 
			unigram_table.uni_count as uni_count_2, 
			(log(a.bi_count) -log(a.uni_count) - log(unigram_table.uni_count)) as score
		FROM 	(
				SELECT * FROM bigram_table JOIN unigram_table ON bigram_table.parent = unigram_table.token
				) as a	
		JOIN unigram_table ON a.child = unigram_table.token			  
		WHERE a.bi_count > 4000
		ORDER BY score DESC
		limit 400000
		'''

					).rdd.take(400000)


    final_trigrams =  sqlContext.sql(
		
		'''
		SELECT 
			pair,
			tri_count,
			(log(tri_count) - log(count1) -log(count2) -log(unigram_table.uni_count)) as score
		FROM(
			SELECT
				pair,
				tri_count,
				count1,
				child1,
				child2,
				unigram_table.uni_count as count2
			FROM (	
				SELECT 
				pair,
				child1,
				child2,
				tri_count,
				unigram_table.uni_count as count1 
				FROM trigram_table JOIN unigram_table ON trigram_table.parent = unigram_table.token
					) as a	
			JOIN unigram_table ON a.child1 = unigram_table.token
					) as b
		JOIN unigram_table ON b.child2 = unigram_table.token			
		WHERE tri_count > 3000
		ORDER BY score DESC
		limit 300000				  
		
		'''

					).rdd.take(300000)


    for row in final_bigrams:
	BI_GRAM_TOKENS.add(row.pair)

    for row in final_trigrams:
	TRI_GRAM_TOKENS.add(row.pair)


	
