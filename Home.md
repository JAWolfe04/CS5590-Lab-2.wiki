Welcome to the CS5590-Lab-2 wiki!
* [Team Details](#Team-Details)
* [Hadoop MapReduce Algorithm](#Hadoop-MapReduce-Algorithm)
* [Spark Data Frames](#Spark-Data-Frames)
* [Spark Streaming](#Spark-Streaming)
* [Spark Graphx](#Spark-Graphx)

# Team Details
<table>
    <tr>
        <th>Student</th>
        <th>Email</th>
        <th>Github ID</th>
        <th>Class ID</th>
        <th>Contribution</th>
    </tr>
    <tr>
        <td>Acikgoz, Mehmet</td>
        <td>ma96f@mail.umkc.edu</td>
        <td>acikgozmehmet</td>
        <td>1</td>
        <td>Perform Word-Count on Twitter Streaming Data using Spark</td> 
    </tr>
    <tr>
        <td>Attaluri, Lalith Chandra</td>
        <td>la4kf@mail.umkc.edu</td>
        <td>LalithChandraAttaluri</td>
        <td>4</td>
        <td>Question 2 Spark Data Frames</td>
    </tr>
    <tr>
        <td>Karumanchi, Pranitha Saroj</td>
        <td>pkt59@mail.umkc.edu</td>
        <td>pranithakarumanchi99</td>
        <td>7</td>
        <td>Hadoop MapReduce Algorithm</td>
    </tr>
    <tr>
        <td>Wolfe, Jonathan Andrew</td>
        <td>jawhf4@mail.umkc.edu</td>
        <td>JAWolfe04</td>
        <td>17</td>
        <td>Spark Graphx Task</td>
    </tr>
</table>





# Spark Streaming
## Use Case: Perform Word-Count on Twitter Streaming Data using Spark.
***
### Overview

Spark Streaming is an extension of the core Spark API that enables scalable, high-throughput, fault-tolerant stream processing of live data streams. Data can be ingested from many sources like Kafka, Flume, Kinesis, or TCP sockets, and can be processed using complex algorithms expressed with high-level functions like map, reduce, join and window. Finally, processed data can be pushed out to filesystems, databases, and live dashboards.

Internally, it works as follows. Spark Streaming receives live input data streams and divides the data into batches, which are then processed by the Spark engine to generate the final stream of results in batches.

### Objective:
* Perform Word-Count on Twitter Streaming Data using Spark

## Count Hashtags in a Twitter Stream Using Windows.

We can implement word count algorithm on Twitter messages with static and dynamic approaches. The static approach is to pass all the tweets and perform the word count from the beginning of the time we started the Spark application. However, this would approach is not most accurate one since Twitter messages are time-bounded and they have a trend. The other approach is to use window operations in order to find the trends in Twitter messages. Here we will implement the second approach.

First of all, we connect to a socket where Twitter messages are streamed in. For doing that we need to create a Twitter Developer account and have the credentials to use the streaming. Then we used the following code which makes use of tweepy library to stream the Twitter messages to the console. We also filtered data by only English language.

![](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/Documentation/code1.png)

[Please feel free to click on the link to reach the code](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/SourceCode/TweetStreaming.py)

We connect to a socket where the Twitter messages are streamed in. I would like to emphasis that we are also interested in the timestamp of the Twitter messages, since we will implement window operations on the messages.

In order to count hashtags, we'll tokenize every Twitter message in order  to get the hashtags.  All the words that do not start with a hashtag are marked as nonTag. Then we add these tags to the dataframe. Finally we perform the following transformations to get the hashtags using window

* We filter out all rows that are nonTag words.
* We group by window and count the hashtags within the window interval. We use a window size of 50 secs and sliding interval of 30 seconds so that we will see the trends at 50 second interval.

![](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/Documentation/window_figure.JPG)

* Finally, within every window we group by the tags and count the frequency of every hashtag in a descending order. 

![](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/Documentation/code2.png)

[Please feel free to click o the link to reach the code](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/SourceCode/CountHashtagsWithWindow.py)

## Implementation:

![](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/Documentation/1.png)

![](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/Documentation/2.png)

![](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/Documentation/3.png)

![](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/Documentation/4.png)

![](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/Documentation/5.png)

![](https://github.com/acikgozmehmet/BigDataProgramming/blob/master/Lab2/Documentation/6.png)

**References:**

* https://www.tweepy.org/

* Structured Streaming in Apache Spark 2, PluralSight Course by Janani Ravi

* https://spark.apache.org/docs/latest/streaming-programming-guide.html

# Spark Data Frames

# Hadoop MapReduce Algorithm
This lab task is to find Facebook common friends using spark.

objective: The usecase we are using is A-> BCD, B->ACDE, C->ABDE, D->ABCE, E->BCD. In map phase we will find common friends of the two people. Combine them based on the mutual key and then reduce them to get the common friend list.

 Firstly we will create a mapper class. Every line of the file is split accordingly"",Where the first component is source or base user and the rest is know as users friends list.

Now, we will use reducer class where the data is combined based on the keys like (A,B)OR(B,C) and the friends list is generated. Finally we will come up with a commons friends list(A,B)

Finally, Main class will be used as driver to set mapper class and reducer class which produce the output file by taking the input file.

Conclusion: We use this Mapreduce to find mutual friends of two friends when their list of friends are combined together and filter using reduce.

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part1/documentation/lab2-1.JPG)
## **Mpper**
![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part1/documentation/lab2-2.JPG)
## **Reducer**
![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part1/documentation/lab2-3.JPG)
## **Main code**
![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part1/documentation/lab2-4.1.JPG)
## **Inputs**
![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part1/documentation/lab2-5.JPG)
## **outputs**
![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part1/documentation/lab2-6.JPG)
![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part1/documentation/lab2-7.JPG)



# Question 2 (Spark Dataframes):
## Objective:
There are three datasets given. Using one of them
* We need to create a spark dataframe and perform all the struct types
* Write 10 queries to show different patterns or operations on the dataset
* Perform any 5 queries in Spark RDD’s and Spark Data Frames
## Dataset Used:
The following set of datasets are used for solving this problem
FIFA World Cup: https://www.kaggle.com/abecklas/fifa-world-cup#WorldCupMatches.csv
## Algorithm:
### Part A:
The basic code for building a spark dataframe on a dataset is to import a dataset using its respective location and to define the file format. The data set being considered here is linked to FIFA WORLDCUP.
The following snippet shows the code for building a spark dataframe and various structtypes for respective dataset.
Here various fields are defined using keyword struct that are used for the queries later on.

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/parta_1.PNG)

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/parta_2.PNG)

### Part B:
* **Query 1:**
The below query counts the number of titles won by Brazil.

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query1.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query1_output.PNG)

* **Query 2:**
The below query shows the countries in which the attendance recorded is maximum.

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query2.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query2_output.PNG)

* **Query 3:**
The below query lists out the nations that had recorded more than 30 goals.

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query3.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query3_output.PNG)

* **Query 4:**
The below query sorts out the Years and the goals scored in Descending order

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query4.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query4_output.PNG)

* **Query 5:**
The below query implements Join operation on Matches and Players Dataset

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query5.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query5_output.PNG)

* **Query 6:**
The below query displays the number of matches played in each year

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query6.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query6_output.PNG)

* **Query 7:**
The below query displays the number of matches played in each stadium along with the name of it is listed

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query7.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query7_output.PNG)

* **Query 8:**
The below query lists all the number of times Caudron Rauol  was coach for France

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query8.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query8_output.PNG)

* **Query 9:**
The below query lists statistics of all games played by Sweden in the year 1938

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query9.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query9_output.PNG)

* **Query 10:**
The below query lists the players who are captains from all countries

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query10.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/b_query10_output_updated.PNG)

### Part C:
* **Query 1:**
The following snippet shows a query that is used to display the data relating to the particular year 1998 among the entire dataset. It consists of the code using dataframe and using datafeame-sql query.

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/c_query1.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/c_query1_output.PNG)

* **Query 2:**
The following snippet shows a query that is used to show the number of times a particular country is winner of the worldcup in the descending order.

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/c_query2.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/c_query2_output.PNG)

* **Query 3:**
The following snippet shows a query that is used to display the data of the countries which has a goal score of 89.

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/c_query3.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/c_query3_output.PNG)

* **Query 4:**
The following snippet shows a query that is used to display the maximum qualified teams in the worldcup.

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/c_query4.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/c_query4_output.PNG)

* **Query 5:**
The following snippet shows a query that is used to show the data of the countries that are in third place

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/c_query5.PNG)

Please find the output of the above query

![](https://github.com/JAWolfe04/CS5590-Lab-2/blob/master/part2/Documentation/c_query5_output.PNG)
## The video explaination for Question 2 is below
https://youtu.be/jZlwRhQ8Ty0

The video for question 1
https://www.youtube.com/channel/UCn7LG7Q0nqexaQ1yUaBmZiA


# Spark Graphx
## Introduction
## Input
## Steps
## Output
## Conclusion
## References
1. [Nashville Meetup Network](https://www.kaggle.com/stkbailey/nashville-meetup)