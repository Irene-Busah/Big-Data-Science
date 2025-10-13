"""
===============================================================================
File:           mrjob-eulerpath.py
Author:         Irene Busah
Andrew ID:      ibusah
Date Created:   October 10, 2025
Assignment:     Eulerian Path Detection using MapReduce

Description:
-------------
This MRJob program determines whether a given undirected graph has an
Eulerian Path or an Eulerian Circuit based on vertex degrees.

Input format:
    Each line represents an undirected edge between two vertices:
        <vertex1> <vertex2>

Algorithm (Euler's theorem):
    - A connected graph has an Eulerian Path if it has exactly 0 or 2 vertices
      with odd degree.
    - 0 odd vertices -> Euler Circuit (starts and ends at same node)
    - 2 odd vertices -> Euler Path (starts and ends at different nodes)
    - > 2 odd vertices -> Neither

Implementation:
    Step 1 (Mapper + Reducer):
        Compute the degree (number of edges) for each vertex.
    Step 2 (Mapper + Reducer):
        Count vertices with odd degrees and decide if Euler Path exists.

Example execution:
    python mrjob-eulerpath.py konigsberg.txt -q

Expected output for the Königsberg graph:
    0 3
    1 5
    2 3
    3 3
    "euler" false

===============================================================================
"""


# importing the libraries
from mrjob.job import MRJob
from mrjob.step import MRStep
import sys



class MREulerPath(MRJob):

    # computing the degree of each vertex
    def _get_edges_mapper(self, _, line):
        """
        Reads each edge from the input graph and yields
        for both endpoints of the edge. Each line in the input represents 
        an undirected edge between two vertices.

        Input:
            "0 1"
        
        This means there is an edge connecting vertex 0 and vertex 1.

        Outputs:
            ("0", 1)
            ("1", 1)
        """

        # removing any trailing whitespace and split by space
        parts = line.strip().split()

        # checking if the lines are invalid edges - i.e, do not have exactly two entries
        if len(parts) != 2:
            return

        # extracting the two vertices of the edge
        v1, v2 = parts

        # now, yielding both vertices
        yield v1, 1
        yield v2, 1


    def _count_degrees_reducer(self, key, values):
        """
        Receives all '1's emitted for a specific vertex and sums them up
        to compute its degree (number of edges incident on it).

        Example:
            Input key and values:
                vertex = "0"
                values = [1, 1, 1]
            Reducer output:
                ("0", 3)

        Additionally, prints each vertex's degree to standard output for debugging.
        """

        # adding all '1' to get the total degree of the vertex
        degree = sum(values)

        # printing the debug info
        print(f"{key} {degree}", file=sys.__stdout__)

        # yielding the vertex-degree pairs for the next step -> (vertex, degree)
        yield key, degree



    # implementing the function to determine if the graph has an eulerian path
    def _check_odd_mapper(self, vertex, degree):
        """
        Receives (vertex, degree) pairs from the previous reducer.
        Yield ('odd', 1) for every vertex that has an odd degree.

        A vertex contributes to the count of odd-degree vertices
        if its degree is not divisible by 2.

        Input:
            ("0", 3)
            ("1", 2)
        Output:
            ("odd", 1)   # only vertex 0 emitted since degree = 3 (odd)
        """

        # converting the degree to an integer
        try:
            int_degree = int(degree)
        except ValueError:
            return

        # checking if the vertex degree is odd and yield the results
        if int_degree % 2 == 1:
            yield "odd", 1
        else:
            yield 'odd', 0

    def _decide_eulerian_reducer(self, key, values):
        """
        Receives all ('odd', 1) markers and sums them up to count
        how many vertices in the graph have an odd degree.

        Based on Euler's theorem:
            - If the number of odd-degree vertices is 0, a euler circuit exists
            - If the number is 2, it is an euler path exists
            - Otherwise, neither exists

        Outputs:
            ("Eulerian Path Exists?", True)  if odd_count == 0 or 2
            ("Eulerian Path Exists?", False) otherwise

        Example:
            Input key and values:
                key = "odd"
                values = [1, 1, 1, 1]
            Output:
                ("Eulerian Path Exists?", False)
        """

        # adding the number of odd-degree vertices yielded by the mapper
        odd_count = sum(values)

        # print(f"Number of odd-degree vertices: {odd_count}", file=sys.__stdout__)

        # applying the euler's rule to determine if it is a path or circuit
        if odd_count == 0 or odd_count == 2:
            yield "euler", True
        else:
            yield "euler", False



    # let's define the sequence of steps
    def steps(self):
        """
        Defines the pipeline of MapReduce steps for this MRJob.

        Part 1:
            - Mapper:  Reads graph edges and emits (vertex, 1)
            - Reducer: Sums to compute each vertex's degree

        Part 2:
            - Mapper:  Checks for odd-degree vertices
            - Reducer: Determines if the graph has an Eulerian path/circuit

        Returns:
            A list of MRStep objects defining the job sequence.
        """
        
        return [
            MRStep(mapper=self._get_edges_mapper,
                   reducer=self._count_degrees_reducer),
            MRStep(mapper=self._check_odd_mapper,
                   reducer=self._decide_eulerian_reducer)
        ]


if __name__ == '__main__':
    MREulerPath.run()
