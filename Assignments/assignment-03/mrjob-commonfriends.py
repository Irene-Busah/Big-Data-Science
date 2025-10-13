"""
===============================================================================
File:           mrjob-commonfriends.py
Author:         Irene Busah
Andrew ID:      ibusah
Date Created:   October 11, 2025
Assignment:     Finding Mutual Friends using MapReduce

Description:
-------------
This MRJob program finds all mutual friends between pairs of users
who are already friends in a social network graph.

Input format:
    <Person> : <List of Friends>
Example:
    A : B C D
    B : A C D E
    C : A B D E
    D : A B C E
    E : B C D

Mapper:
    - For each person and each of their friends, emits:
        Key = sorted friend pair (e.g., ("A","B"))
        Value = full friend list of the person.

Reducer:
    - For each friend pair, receives two friend lists.
    - Finds the intersection (mutual friends) of both lists.
    - Outputs:
        ["A", "B"] ["C", "D"]

Example execution:
    python mrjob-mutualfriends.py friends.txt -q

Expected output:
    ["A", "B"] ["C", "D"]
    ["A", "C"] ["B", "D"]
    ["A", "D"] ["B", "C"]
    ["B", "C"] ["A", "D", "E"]
    ["B", "D"] ["A", "C", "E"]
    ["B", "E"] ["C", "D"]
    ["C", "D"] ["A", "B", "E"]
    ["C", "E"] ["B", "D"]
    ["D", "E"] ["B", "C"]

===============================================================================
"""


# importing the relevant libraries
from mrjob.job import MRJob
from mrjob.step import MRStep

import sys
orig_stdout = sys.stdout


class CommonFriends(MRJob):
    # defining the mapper function
    def mapper(self, _, line):
        """
        Yields (pair_friends, friends) for each friendship relation.
        Example:
          A : B C D
          ("A","B") : [B,C,D]
          ("A","C") : [B,C,D]
          ("A","D") : [B,C,D]
        """
        line = line.strip('')
        if not line or ':' not in line:
            return
        
        # splitting and stripping the friend network
        person, friends = line.split(':')
        person = person.strip()
        friends = friends.strip().split(' ')

        # yielding friend pairs and the individual friends - 
        # ["A", "B"]      [["B", "C", "D"], ["A", "C", "D", "E"]]
        # pair_friends = tuple(sorted([person, friend]) for friend in friends)
        for friend in friends:
            pair_friends = tuple(sorted([person, friend]))
            yield pair_friends, friends

    # defining the reducer function
    def reducer(self, key, value):
        """
        Receives all friend lists for each pair and finds the intersection and outputs mutual friends.
        Example: 
        ["A", "B"]      [["B", "C", "D"], ["A", "C", "D", "E"]]
        ["A", "C"]      [["B", "C", "D"], ["A", "B", "D", "E"]]
        ["B", "C"]      [["A", "C", "D", "E"], ["A", "B", "D", "E"]]

        Output:
        ["A", "B"]      ["C", "D"]
        ["A", "C"]      ["B", "D"]
        ["A", "D"]      ["B", "C"]
        """
        friends = list(value)
        
        if len(friends) < 2:
            return
        
        # getting the mutual friends of the pairs(key)
        mutual_friends = set(friends[0]).intersection(set(friends[1]))

        # remove each other from the mutual list if present
        mutual_friends.discard(key[0])
        mutual_friends.discard(key[1])

        yield list(key), sorted(list(mutual_friends))
    


if __name__ == '__main__':
    CommonFriends.run()