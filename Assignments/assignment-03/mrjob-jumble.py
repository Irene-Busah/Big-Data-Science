"""
===============================================================================
File:           mrjob-jumble.py
Author:         Irene Busah
Andrew ID:      ibusah
Date Created:   October 10, 2025
Assignment:     Jumbled Word Solver (Anagram Finder)

Description:
-------------
This MapReduce program finds valid English anagrams for a set of jumbled words
using MRJob. The program takes two input files:
    1. jumble.txt  -> contains scrambled words marked with '?'
    2. sowpods.txt -> official English word list (dictionary)

Mapper:
    - Emits a key = alphabetically sorted letters of each word.
    - Emits value = the original word (preserving '?').

Reducer:
    - Receives all words that share the same sorted key.
    - If the group contains a jumbled word ('?'), outputs the list of
      possible unscrambled words (the jumbled word first).

Example execution:
    python mrjob-jumble.py jumble.txt sowpods.txt -q

Expected output:
    2 ["?velga", "gavel"]
    3 ["?mursee", "emures", "resume"]

===============================================================================
"""

# libraries
from mrjob.job import MRJob
from mrjob.step import MRStep

import sys
orig_stdout = sys.stdout


class MR_program(MRJob):
    def mapper(self, _, line):
        """
        Reads each line from both jumble.txt and sowpods.txt,
        sorts the letters alphabetically, and yields (sorted_letters, word).

        Example:
            Input lines:
                "velga ?"

            Mapper outputs:
                ("aelgv", "?velga")
        """

        # removing extra white spaces
        word = line.strip().lower()

        # ignore the empty lines
        if not word:
            return
        
        if '?' in word:
            word = word.replace(' ?', '?')

        key = ''.join(sorted(word.replace('?', '')))
        yield key, word  # aelgv -> ?velga


    def reducer(self, key, values):
        """
        Receives all words that share the same sorted-letter key and identifies anagram groups.
        If a jumbled word (marked with '?') is present, it outputs the jumbled word together
        with its valid dictionary matches.

        Example:
            Input key and values:
                Key: "aelgv"
                Values: ["?velga", "gavel"]

            Reducer output:
                (2, ["?velga", "gavel"])
        """

        # aelgv -> ["?velga", "gavel"]
        lst = list(values)
        
        # checking if the word is jumbled
        is_jumbled = any('?' in word for word in lst)

        # if yes, output the jumbled word and all possible matches
        if is_jumbled:
            lst.sort(key=lambda word: (0 if '?' in word else 1, word))
            yield len(lst), lst

if __name__ == '__main__':
    MR_program.run()
    
