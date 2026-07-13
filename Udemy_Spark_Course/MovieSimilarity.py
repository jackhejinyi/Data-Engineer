from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import StructType, StructField, IntegerType, LongType, StringType
import sys

def calculateCosineSimilarity(sc, data):
    movieScores = data \
        .withColumn("xy", func.col("rating1") * func.col("rating2")) \
        .withColumn("xx", func.col("rating1") * func.col("rating1")) \
        .withColumn("yy", func.col("rating2") * func.col("rating2"))
    
    movieSimilarity = movieScores \
        .groupBy("movie1", "movie2") \
        .agg(func.sum(func.col("xy")).alias("numerator"), \
             (func.sqrt(func.sum(func.col("xx"))) * func.sqrt(func.sum(func.col("yy")))).alias("denominator"), \
             func.count(func.col("xy")).alias("numbPair"))

    results = movieSimilarity \
        .withColumn("score", \
                    func.when(func.col("denominator") != 0, func.col("numerator") / func.col("denominator")) \
                        .otherwise(0)) \
        .select("movie1", "movie2", "score", "numbPair")
    return results

def getMovieName(movieTitles, movieId):
    result = movieTitles.filter(func.col("movieID") == movieId) \
        .select("movieTitle").collect()[0]
    
    return result[0]

sc = SparkSession.builder.appName("MovieSimilarities").master("local[*]").getOrCreate()

movieTitlesSchema = StructType([
    StructField("movieID", IntegerType(), True),
    StructField("movieTitle", StringType(), True)])

moviesSchema = StructType([
    StructField("userID", IntegerType(), True),
    StructField("movieID", IntegerType(), True),
    StructField("rating", IntegerType(), True),
    StructField("timestamp", LongType(), True)])


# Load data
movieTitles = sc.read.option("sep", "|").option("charset", "ISO-8859-1").schema(movieTitlesSchema).csv("file:///C:/Jack/MyCodes/Files/ml-100k/ml-100k/u.item")
movies = sc.read.option("sep", "/t").schema(moviesSchema).csv("file:///C:/Jack/MyCodes/Files/ml-100k/ml-100k/u.data")

# Transform data
ratings = movies.select("userID", "movieID", "rating")
# Self join and convert data frame to (movie1, movie2, rating1, rating2)
moviePairs = ratings.alias("ratings1") \
    .join(ratings.alias("ratings2"), \
         func.col("ratings1.userID") == func.col("ratings2.userID") \
         & func.col("ratings1.movieID") < func.col("ratings2.movieID")) \
    .select(func.col("ratings1.movieID").alias("movie1"), \
            func.col("ratings2.movieID").alias("movie2"), \
            func.col("ratings1.rating").alias("rating1"), \
            func.col("ratings2.rating").alias("rating2"))

moviePairsSimilarity = calculateCosineSimilarity(sc, moviePairs).cache()

if (len(sys.argv) > 1):
    scoreThreshold = 0.97
    cosineOccurrenceThreshold = 50.0
    movieID = int(sys.argv[1])

    filteredResults = moviePairsSimilarity \
        .filter((func.col("movie1") == movieID | func.col("movie2") == movieID) & \
            func.col("score") > scoreThreshold  & \
            func.col("numbPair") > cosineOccurrenceThreshold) \
        .sort(func.col("score").desc()) \
        .take(10)

    print("Top 10 similar movies for " + getMovieName(movieTitles, movieID))
    for result in filteredResults:
        similarityMovieID = result.movie1
        if (similarityMovieID == movieID):
            similarityMovieID == result.movie2
        print(getMovieName(movieTitles, similarityMovieID) + 
              "\tscore: " + str(result.score) + 
              "\strength: " + str(result.numbPair))

