"""
===============================================================================
File:           mrjob-matmul-v1.py
Author:         Irene Busah
Andrew ID:      ibusah
Date Created:   October 11, 2025
Assignment:     Sparse Matrix Multiplication - Version 1

Description:
-------------
This program implements Version 1 of Sparse Matrix Multiplication using the
MapReduce paradigm via the MRJob library in Python.

The goal of this version is NOT to perform arithmetic but to correctly route
the non-zero entries of two sparse matrices (A and B) to the appropriate
reducers corresponding to each cell [i,j] of the output matrix C.

Each matrix element is represented in sparse form:
    <MatrixName> <Row> <Column> <Value>

Example:
    A 0 1 b      # means A[0][1] = b
    B 2 0 k      # means B[2][0] = k

Run as:
    python mrjob-matmul-v1.py A-letters.txt B-letters.txt -M 2,3,3,2 -q | sort

The reducer for each cell [i,j] collects all elements needed to compute that
cell, verifying that the correct values from A and B are routed together.

Expected output:
    [0,0] ["a","b","c","g","i","k"]
    [0,1] ["a","b","c","h","j","l"]
    [1,0] ["d","e","f","g","i","k"]
    [1,1] ["d","e","f","h","j","l"]

===============================================================================
"""


# importing the relevant libraries
from mrjob.job import MRJob
from mrjob.step import MRStep

class MRSparseMatMulV1(MRJob):

    def configure_args(self):
        """
        Adds custom command-line arguments for MRJob.
        """

        super(MRSparseMatMulV1, self).configure_args()
        self.add_passthru_arg('-M', '--matrix-dims', help="Dimensions m,n,n2,p (e.g. 2,3,3,2)")

    def mapper(self, _, line):
        """
        Reads each matrix entry and emits keys representing the cells
        of the output matrix C[i][j] that this value contributes to.

        Input line format:
            matrix_name row column value
            "    A       0    1      b    " 
            "    B       2    0      k    "

        Yields:
            Key   = [i, j]  (position in the result matrix C)
            Value = symbol or number (example, 'a', 'b', 'k')

        Example:
            A 0 1 b  →  ([0,0], 'b'), ([0,1], 'b')
            B 2 0 k  →  ([0,0], 'k'), ([1,0], 'k')
        """

        # strippping and splitting the input line
        parts = line.strip().split()

        # let's return if the length of the parts are not 4
        # thus, it doesn't fit the input pattern
        if len(parts) != 4:
            return

        # reading the row, column, value and the matrix name
        matrix, row, col, value = parts
        row, col = int(row), int(col)

        # let's get the matrices dimensions
        # matrix A is of shape (rows_A × cols_A), B is (rows_B × cols_B)
        rows_A, cols_A, rows_B, cols_B = map(int, self.options.matrix_dims.split(','))


        # for Matrix A
        if matrix == 'A':
            # A[i][k] -> row = row_index, col = col_index
            for output_col in range(cols_B):
                yield [row, output_col], value

        # for Matrix B
        elif matrix == 'B':
            # B[k][j] contributes to C[i][j] for all i
            for output_row in range(rows_A):
                yield [output_row, col], value

    def reducer(self, key, values):
        """
        Collects all matrix values that contribute to a given cell [i, j]
        in the resulting matrix C.

        Input:
            Key    = [i, j]
            Values = sequence of entries from A and B that map to this cell.

        Output:
            ([i, j], [list_of_values])

        Example:
            Input:
                Key: [0, 0]
                Values: ['a', 'b', 'c', 'g', 'i', 'k']
            Output:
                [0,0] ["a","b","c","g","i","k"]
        """
        yield key, list(values)


if __name__ == '__main__':
    MRSparseMatMulV1.run()
