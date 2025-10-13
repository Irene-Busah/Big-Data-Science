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
        fields = line.split('|')

        if len(fields) == 3:  # customers
            name, comment, code = fields
        else: # country
            country, code = fields
        
        yield code, fields

    def reducer(self, key, values):  # values is a generator
        # yield key, f(values)
        lst = list(values)
        T1 = []
        T2 = []

        for x in lst:
            if len(x) == 2:
                T1.append(x)
            else:
                T2.append(x)
        
        for x in T1:
            for y in T2:
                yield key, x+y

if __name__ == '__main__':
    # change to match the name of the class
    MR_program.run()
    
