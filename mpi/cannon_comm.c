/* Cannon communication-only benchmark, one MPI rank per node.
 * Usage: cannon_comm BLOCK_SIDE [REPETITIONS]
 * Output: one row per rank/repetition, elapsed seconds and outgoing MB/s.
 * No disk I/O, local multiplication, or application serialization is timed.
 */
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <limits.h>
#include <string.h>

int main(int argc, char **argv) {
    int rank, p, q = 1, len;
    
    MPI_Init(&argc, &argv);
    
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &p);

    while ((long long) q * q < p) ++q;

    int b = (argc > 1) ? atoi(argv[1]) : 1800;
    int reps = (argc > 2) ? atoi(argv[2]) : 5;
    long long n = (long long) b * b;
    if ((long long) q * q != p || q < 2 || b < 1 || n > INT_MAX || reps < 1) {
        if(rank == 0) fprintf(stderr, "Use a square rank count >=4 and positive block size/repetitions.\n");
        MPI_Finalize();
        return 1;
    }
    int count = (int)n;
    size_t bytes = (size_t) count * sizeof(double);
    double *a = malloc(bytes), *bmat = malloc(bytes),
           *ar = malloc(bytes), *br = malloc(bytes);
    double *times = (rank == 0) ? malloc((size_t) p * sizeof(double)) : NULL;
    char host[MPI_MAX_PROCESSOR_NAME]={0};
    char *hosts = (rank == 0) ? calloc((size_t) p, MPI_MAX_PROCESSOR_NAME) : NULL;
    if (!a || !bmat || !ar || !br || (rank == 0 && (!times || !hosts)))
        MPI_Abort(MPI_COMM_WORLD, 2);
    /* Touch every buffer before timing. */
    for (int i = 0 ; i < count; ++i) {
        a[i] = rank + 1;
        bmat[i] = rank + 2;
        ar[i] = 0;
        br[i] = 0;
    }
    MPI_Get_processor_name(host, &len);
    MPI_Gather(host, MPI_MAX_PROCESSOR_NAME, MPI_CHAR, hosts,
               MPI_MAX_PROCESSOR_NAME, MPI_CHAR, 0, MPI_COMM_WORLD);
    int row = rank / q, col = rank % q;
    int left = row * q + (col + q - 1) % q, right = row * q + (col + 1) % q;
    int up = ((row + q - 1) % q) * q + col, down = ((row + 1) % q) * q + col;
    if (rank == 0) {
        fprintf(stderr, "ranks=%d block=%d bytes_per_block=%zu\n", p, b, bytes);
        for (int i = 0; i < p; ++i) {
            for(int j = 0; j < i; ++j) {
                if (!strcmp(hosts + i * MPI_MAX_PROCESSOR_NAME, hosts + j * MPI_MAX_PROCESSOR_NAME)) {
                    fprintf(stderr, "ERROR: multiple ranks on the same host\n");
                    MPI_Abort(MPI_COMM_WORLD, 3);
                }
            }
        }
        puts("ranks,block,rep,rank,host,seconds,out_MBps");
    }
    for (int rep = 0; rep <= reps; ++rep) {
        MPI_Request req[4];
        MPI_Barrier(MPI_COMM_WORLD);
        double t = MPI_Wtime();
        MPI_Irecv(ar, count, MPI_DOUBLE, right, 1, MPI_COMM_WORLD, &req[0]);
        MPI_Irecv(br, count, MPI_DOUBLE, down, 2, MPI_COMM_WORLD, &req[1]);
        MPI_Isend(a, count, MPI_DOUBLE, left, 1, MPI_COMM_WORLD, &req[2]);
        MPI_Isend(bmat, count, MPI_DOUBLE, up, 2, MPI_COMM_WORLD, &req[3]);
        MPI_Waitall(4, req, MPI_STATUSES_IGNORE);
        double dt = MPI_Wtime() - t;
        if (rep == 0) continue; /* warm-up */
        MPI_Gather(&dt, 1, MPI_DOUBLE, times, 1, MPI_DOUBLE, 0, MPI_COMM_WORLD);
        if (rank == 0) {
            double max = 0;
            for (int i = 0; i < p; ++i) {
                if (times[i] > max) max = times[i];
                printf("%d,%d,%d,%d,%s,%.9f,%.3f\n", p, b, rep, i, hosts+i*MPI_MAX_PROCESSOR_NAME, times[i], 2.0*bytes/1e6/times[i]);
            }
            fprintf(stderr, "rep=%d max_s=%.9f effective_per_node_MBps=%.3f\n", rep, max, 2.0*bytes/1e6/max);
        }
    }
    free(a);
    free(bmat);
    free(ar);
    free(br);
    free(times);
    free(hosts);
    MPI_Finalize();
    return 0;
}

