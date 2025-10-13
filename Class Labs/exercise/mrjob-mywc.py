# Template for writing MapReduce programs using mrjob
# % python mrjob-template.py <input file>  -q

from mrjob.job import MRJob
from mrjob.step import MRStep

import sys
orig_stdout = sys.stdout
# print(..., file=orig_stdout) 

# change the name of the class
class MR_program(MRJob):

    def mapper(self, _, line):
        # yield key, value
        # yield "line", 1

        words = line.split()

        ans = len(words)
        char = len(line) 

        yield "word", ans

        yield "char", char+ 1

        # for word in words:
        #     yield "word", 1
        
        yield 'line', 1

    def reducer(self, key, values):  # values is a generator
        # yield key, f(values)
        lst = list( values )
        ans = sum(lst)

        yield key, ans

if __name__ == '__main__':
    # change to match the name of the class
    MR_program.run()
    
