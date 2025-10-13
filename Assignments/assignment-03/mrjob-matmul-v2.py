"""
===============================================================================
File:           mrjob-matmul-v2.py
Author:         Irene Busah
Andrew ID:      ibusah
Date Created:   October 11, 2025
Assignment:     Sparse Matrix Multiplication - Version 2

Description:
-------------
This MRJob program implements Version 2 of Sparse Matrix Multiplication
using MapReduce.  Unlike Version 1 (which only routed elements), this version
performs the actual arithmetic multiplication and summation for each output
cell of the product matrix C = A x B.

Each line in the input files represents one non-zero entry in either matrix A
or matrix B, written as:

    A i k val   --> entry A[i][k] = val
    B k j val   --> entry B[k][j] = val

Command-line usage:
    python mrjob-matmul-v2.py m1.txt m2.txt -M 2,3,3,2 -q | sort

The -M argument specifies the dimensions:
    A is (rows_A x cols_A)
    B is (rows_B x cols_B)
    and cols_A must equal rows_B

===============================================================================
"""

# importing libraries
from mrjob.job import MRJob
from mrjob.step import MRStep

class MRSparseMatMulV2(MRJob):

    def configure_args(self):
        """
        Adds custom command-line arguments for MRJob.
        """

        super(MRSparseMatMulV2, self).configure_args()
        self.add_passthru_arg('-M', '--matrix-dims', help="Dimensions m,n,n2,p (e.g. 2,3,3,2)")

    def mapper(self, _, line):
        """
        Reads each matrix entry and yields key-value pairs tagged with
        enough information for the reducer to compute the corresponding
        product terms.

        Input line format:
            matrix_name row column value
            "    A       0    1      b    " 
            "    B       2    0      k    "

        Yields:
            Key   = [i, j]  (position in the result matrix C)
            Value = ('A' or 'B', shared_index, numeric_value)

        Example:
            A 0 1 5 --> ((0,0), ('A', 1, 5)), ((0,1), ('A', 1, 5))
            B 2 0 4 --> ((0,0), ('B', 2, 4)), ((1,0), ('B', 2, 4))

        """

        # splitting the current line into its components
        # "A 0 1 5" ---> Matrix A, row 0, column 1, value 5
        parts = line.strip().split()

        # validating that the line has exactly 4 components
        # meaning, valid input
        if len(parts) != 4:
            return  

        # unpacking the parts into their respective variables
        matrix_name, row, col, value = parts


        # converting the row and column indices to integers
        row, col = int(row), int(col)
        value = float(value)

        # parsing the matrix dimensions
        # A has shape (rows_A x cols_A)
        # B has shape (rows_B x cols_B)
        rows_A, cols_A, rows_B, cols_B = map(
            int, self.options.matrix_dims.split(',')
        )

        # For Matrix A
        if matrix_name == 'A':
            # each A[i][k] contributes to every C[i][j] (same row, all columns j)
            for output_col in range(cols_B):
                yield (row, output_col), ('A', col, value)

        # For Matrix B
        elif matrix_name == 'B':
            # each B[k][j] contributes to every C[i][j] (same column, all rows i)
            for output_row in range(rows_A):
                yield (output_row, col), ('B', row, value)


    def reducer(self, key, values):
        """
        Receives all A and B entries that contribute to one output cell C[i][j].
        Pairs matching A[i][k] with B[k][j],
        multiplies them, and sums the results.

        Input:
            Key   = (i, j)
            Values = [('A', k, a_val), ('B', k, b_val), ...]

        Output:
            ([i, j], product_sum)   — for only non-zero
            [0, 0]  4.0
            [0, 1]  1.0
            [1, 0]  2.0
            [1, 1]  2.0
        """

        # separating the incoming values by matrix tag
        mat_A_entries = {}
        mat_B_entries = {}

        for tag, shared_index, value in values:
            if tag == 'A':
                mat_A_entries[shared_index] = value
            else:
                mat_B_entries[shared_index] = value

        # computing the sum of elementwise products across shared indices
        total_sum = 0
        for shared_index, a_val in mat_A_entries.items():
            if shared_index in mat_B_entries:
                total_sum += a_val * mat_B_entries[shared_index]

        # output only non-zero entries to keep result sparse
        if total_sum != 0:
            yield list(key), total_sum


if __name__ == '__main__':
    MRSparseMatMulV2.run()
