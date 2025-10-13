# How to handle command line arguments in an mrjob program
# Try it out with something like:
#
#    python mrjob-command-line-args.py mrjob-command-line-args.py -M 27 -q

# Template for writing MapReduce programs using mrjob
# % python mrjob-template.py <input file>  -q

import sys
orig_stdout = sys.stdout


from mrjob.job import MRJob
from mrjob.step import MRStep

# change the name of the class
class MR_program(MRJob):
    
    def configure_args(self):
        super(MR_program, self).configure_args()
        self.add_passthru_arg('-M')    ##  <--- specify which new command line args are used
    
    def mapper(self, _, line):
        print(self.options.M, file=orig_stdout)          # <-- access the values of the args from self.options.<arg>


if __name__ == '__main__':
    # change to match the name of the class
    MR_program.run()
    
