from mrjob.job import MRJob
from mrjob.step import MRStep
import logging

import sys
orig_stdout = sys.stdout
 

# Configure logging for MRJob
logging.basicConfig(
    level=logging.INFO,
    format='%(message)s',
    filename='pagerank-trace.log',
    filemode='w'
)


class MR_program(MRJob):
    """
    Implements the iterative PageRank algorithm using the MRJob framework.

    The job consists of an initial mapping step (mapper_1) to establish the
    initial rank distribution and graph structure, followed by several
    iterative MapReduce steps (mapper_2 and reducer_1) to update ranks,
    and a final step (reducer_2) to output the converged PageRank values.

    Command-line arguments are used to define graph parameters and execution logic.

    Command-line arguments:
    --nodes : Total number of nodes in the graph
    --beta  : Damping factor for PageRank (typically 0.85)
    --iter  : Number of iterations to run
    """

    def configure_args(self):
        """Add command-line arguments for nodes, beta, and iterations."""
        super(MR_program, self).configure_args()
        self.add_passthru_arg('--nodes')
        self.add_passthru_arg('--beta')
        self.add_passthru_arg('--iter')



    def mapper_1(self, _, line):
        """
        Mapper for the initial PageRank setup.

        This mapper parses the adjacency list and performs two main tasks:
        1. Emits the node's neighbors list to preserve the graph structure.
        2. Emits initial rank contributions to all neighbors based on a uniform rank.

        Args:
            _: Key (ignored by MRJob, typically None for input file lines).
            line (str): A line from the input graph file: 'node neighbor_1 neighbor_2'

        Yields:
            tuple: (node_id, ('neighbors', list_of_neighbors)) to preserve graph structure.
            tuple: (neighbor_id, ('contribution', rank_contribution)) for rank distribution.
        """
        total_nodes = int(self.options.nodes)

        # getting the node and its neighbors from input line
        node, *neighbors = line.strip().split()

        # uniform initial rank - 1/N
        initial_rank = 1 / total_nodes  

        # let's emit the neighbors for graph structure
        yield node, ('neighbors', neighbors)

        # emitting the rank contributions
        if neighbors:
            for neighbor in neighbors:
                yield neighbor, ('contribution', initial_rank / len(neighbors))
        else:
            # sink node distributes evenly to all nodes
            for i in range(total_nodes):
                yield chr(65 + i).encode('utf-8'), ('contribution', initial_rank / total_nodes)



    def reducer_1(self, x, pr_y_by_n_or_nbrs_of_x):
        """
        Reducer for iterative PageRank updates.

        This reducer collects all incoming rank contributions, combines them,
        retains the graph structure, and calculates the new PageRank value
        using the damping factor (beta).

        Args:
            x (str/bytes): The current node ID.
            pr_y_by_n_or_nbrs_of_x (iterable): An iterable of tuples, where each tuple is
                                              either ('neighbors', list) or ('contribution', float).

        Yields:
            tuple: (node_id, (new_rank, neighbors_list)) for the next iteration's mapper.
        """

        num_nodes = int(self.options.nodes)
        beta = float(self.options.beta)

        # decoding the node name x from bytes to string if necessary for processing
        if isinstance(x, bytes):
            x = x.decode('utf-8')

        total_contribution = 0.0
        neighbors = []

        # process incoming records to sum contributions and find the neighbor list
        for val_type, val in pr_y_by_n_or_nbrs_of_x:
            # decode val_type before comparison
            if isinstance(val_type, bytes):
                val_type = val_type.decode('utf-8')

            if val_type == 'neighbors':
                # ensuring all the neighbor IDs are decoded strings before storing the list
                neighbors = [n.decode('utf-8') if isinstance(n, bytes) else n for n in val]

            elif val_type == 'contribution':
                # sum all rank contributions
                total_contribution += float(val)

        # computing the new PageRank using the PageRank formula: (1-beta)/N + beta * sum(contributions)
        new_rank = (1 - beta) / num_nodes + beta * total_contribution

        # trace output to log file for debugging
        logging.info(
            f"TRACE: Node={x}, Neighbors={neighbors}, "
            f"Total Contribution={total_contribution:.6f}, New Rank={new_rank:.6f}"
        )

        # emit updated rank and preserved neighbors list for the next iteration's mapper_2
        yield x, (new_rank, neighbors)



    def mapper_2(self, x, rank_and_neighbors):
        """
        Mapper for all iterations after the first.

        This mapper takes the previous step's calculated rank and redistributes
        it as contributions to its neighbors.

        Args:
            x (str/bytes): The node ID.
            rank_and_neighbors (tuple): A tuple containing (rank, neighbors_list)
                                        from the previous reducer's output.

        Yields:
            tuple: (neighbor_id, ('contribution', rank_contribution)) for rank distribution.
            tuple: (node_id, ('neighbors', neighbors_list)) to preserve graph structure.
        """

        # unpacking the values from the previous reducer's output
        rank, neighbors = rank_and_neighbors
        total_nodes = int(self.options.nodes)

        # distributes the rank to neighbors
        if neighbors:
            for neighbor in neighbors:
                yield neighbor, ('contribution', rank / len(neighbors))
        else:
            # sink node distributes evenly to all nodes
            for i in range(total_nodes):
                yield chr(65 + i).encode('utf-8'), ('contribution', rank / total_nodes)

        # emitting the neighbors to preserve graph structure for the reducer
        yield x, ('neighbors', neighbors)



    def reducer_2(self, x, pr_y_by_n_or_nbrs_of_x):
        """
        The reducer to calculate and output the final, converged PageRank values.

        Args:
            x (str/bytes): The node ID.
            pr_y_by_n_or_nbrs_of_x (iterable): An iterable of tuples, where each tuple is
                                              either ('neighbors', list) or ('contribution', float).

        Yields:
            tuple: (node_id, final_rank) rounded to 4 decimal places.
        """
        num_nodes = int(self.options.nodes)
        beta = float(self.options.beta)

        # decoding the node name x from bytes to string for final output
        if isinstance(x, bytes):
            x = x.decode('utf-8')

        total_contribution = 0.0
        neighbors = []

        # adds the contributions and preserve neighbor list (not used here)
        for val_type, val in pr_y_by_n_or_nbrs_of_x:
            if isinstance(val_type, bytes):
                val_type = val_type.decode('utf-8')

            if val_type == 'neighbors':
                # decoding neighbor names
                neighbors = [neighbor.decode('utf-8') if isinstance(neighbor, bytes) else neighbor for neighbor in val]
            elif val_type == 'contribution':
                # sum all rank contributions from the last iteration
                total_contribution += float(val)

        # compute the final rank using the PageRank formula
        final_rank = (1 - beta) / num_nodes + beta * total_contribution

        # yield the final node ID and its rank
        yield x, round(final_rank, 4)



    def steps(self):
        """
        Defines the sequence of MapReduce steps for the PageRank job.

        The job structure is
        1. Initialization: mapper_1 (initial rank) ---> reducer_1
        2. Iteration: (iter - 1) times [mapper_2 (redistribute) ---> reducer_1 (update)]
        3. Final Output: mapper_2 (final redistribution) ---> reducer_2 (final rank output)

        Returns:
            list: A list of MRStep objects defining the job pipeline.
        """
        iter_count = int(self.options.iter)

        # initialize and perform the first rank update
        steps = [MRStep(mapper=self.mapper_1, reducer=self.reducer_1)]

        # perform (N-1) more updates using mapper_2 and reducer_1
        for _ in range(iter_count - 1):
            steps.append(MRStep(mapper=self.mapper_2, reducer=self.reducer_1))

        steps.append(MRStep(mapper=self.mapper_2, reducer=self.reducer_2))
        return steps


if __name__ == '__main__':
    MR_program.run()
