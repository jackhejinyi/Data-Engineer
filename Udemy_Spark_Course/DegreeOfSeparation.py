from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local").setAppName("DegreeOfSeparation")
sc = SparkContext(conf=conf)

# The characters we wish to find the degree of separation between:
startCharacterID = 5306 #SpiderMan
targetCharacterID = 14  #ADAM 3,031 (who?)
hitCounter = sc.accumulator(0) # Set an accumulator with intial value 0

def convertToBFS(line):
    data = line.split(" ")
    hero = int(data[0])
    connections = []
    distance = 9999
    color = "WHITE" # WHITE, GREY, BLACK -> Unprocessed, start, processed
    for connection in data[1:]:
        connections.append(int(connection))
    
    if (hero == startCharacterID):
        color = "GREY"
        distance = 0

    return (hero, (connections, distance, color))

def bfsMap(node):
    hero = node[0]
    data = node[1]
    connections = data[0]
    distance = data[1]
    colo = data[2]

    results = []

    if (colo == "GREY"):
        for connection in connections:
            if (connection == targetCharacterID):
                hitCounter.add(1)
            results.append(connection, ([], distance + 1, "GREY"))
    # Update color for current node
    colo = "BLACK"
    # Keep current node with the lated colo
    results.append(hero, (connections, distance, colo))

    return results

def bfsReduce(data1, data2):
    edges1 = data1[0]
    edges2 = data2[0]
    distance1 = data1[1]
    distnace2 = data2[1]
    colo1 = data1[2]
    colo2 = data2[2]

    edges = []
    distance = 9999
    colo = colo1

    # There are duplcates, at least two same nodes: one is original, 
    # another is created by bfsMap
    if (len(edges1) > 0):
        edges.extend(edges1)
    if (len(edges2) > 0):
        edges.extend(edges2)
    
    if (distance1 < distance):
        distance = distance1
    if (distnace2 < distance):
        distance = distnace2
    
    if (colo1 == "WHITE" and (colo2 == "GREY" or colo2 == "BLACK")):
        colo = colo2
    if (colo1 == "GREY" and colo2 == "BLACK"):
        colo = colo2
    if (colo2 == "WHITE" and (colo1 == "GREY" or colo1 == "BLACK")):
        colo = colo1
    if (colo2 == "GREY" and colo1 == "BLACK"):
        colo = colo1

    return (edges, distance, colo)

rdd = sc.textFile("file://C:\Jack\MyCodes\Files\Marvel+Graph.txt") # Update the path

iteratedRdd = rdd.map(convertToBFS)

# Main
for iteration in range(0, 10):
    print("Running BFS iteration# " + str(iteration + 1))
    mapped = iteratedRdd.flatMap(bfsMap)

    print("Processing " + str(mapped.count()) + " values.")
    if (hitCounter.value > 0):
        print("Hit the target character! From " + str(hitCounter.value) \
            + " different direction(s).")
        break

    iterationRdd = mapped.reduceByKey(bfsReduce)


