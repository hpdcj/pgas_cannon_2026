#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <math.h>
#include <time.h>
#include <omp.h>

int get_number_of_cols(char *line) {
    char* ptr = line;
    char* end;
    int c = 0;
    while (1) {
        strtod(ptr, &end);
        if (ptr == end) {
            break; // no more numbers
        }
        c++;
        ptr = end;
    }
    return c;
}

double* alloc_matrix(int n) {
    double* matrix = calloc(n * n, sizeof(double));
    return matrix;
}

double* read_submatrix(FILE* f, int n, int sizePerProc, int myI, int myJ) {
    double* matrix = alloc_matrix(sizePerProc);

    int rowStart = myI * sizePerProc;
    int rowEnd   = rowStart + sizePerProc;

    int colStart = myJ * sizePerProc;
    int colEnd   = colStart + sizePerProc;
    double val;

    for (int y = 0; y < n; y++) {
        for (int x = 0; x < n; x++) {
            if (fscanf(f, "%lf", &val) != 1) {
                fprintf(stderr, "Error reading file!\n");
                fclose(f);
                free(matrix);
                return NULL;
            }

            if ((y >= rowStart && y < rowEnd) && (x >= colStart && x < colEnd)) {
                matrix[(y - rowStart) * sizePerProc + (x - colStart)] = val;
            }
        }
    }

    return matrix;
}

void add_multiply(double* matrixC, double* matrixA, double* matrixB, int n) {
#pragma omp taskloop
    for (int y = 0; y < n; ++y) {
        for (int k = 0; k < n; ++k) {
            double aYK = matrixA[y*n + k];
            for (int x = 0; x < n; ++x) {
                matrixC[y*n + x] += aYK * matrixB[k*n + x];
            }
        }
    }
#pragma omp taskwait
}

void print_matrix(FILE* f, double* matrix, int n) {
    for (int y = 0; y < n; y++) {
        for (int x = 0; x < n; x++) {
            fprintf(f, "%5.1lf ", matrix[y * n + x]);
        }
        fprintf(f, "\n");
    }
}

void swap(double** a, double** b) {
    double* tmp = *a;
    *a = *b;
    *b = tmp;
}


int main(int argc, char *argv[]) {
    if (argc < 4) {
        fprintf(stderr, "Usage:\n\t%s <matrix-A> <matrix-B> <matrix-C%%d>\n", argv[0]);
        return 1;
    }
    MPI_Init(&argc, &argv);

    int rank, size;

    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    int size_sqrt = sqrt(size);
    if (size_sqrt * size_sqrt != size) {
        fprintf(stderr, "Number of processes should be a perfect square (%d^2<>%d)\n", size_sqrt, size);
        MPI_Finalize();
        return 1;
    }

    double startTime = MPI_Wtime();

    int n;
    int sizePerProc;
    int myI = rank % size_sqrt;
    int myJ = rank / size_sqrt;
    int k = (myI + myJ) % size_sqrt;

    FILE* fileA = fopen(argv[1], "r");
    if (fileA == NULL) {
        fprintf(stderr, "File not found: %s\n", argv[1]);
        MPI_Finalize();
        return 1;
    } else {
        char *line = NULL;
        size_t line_n = 0;
        if (getline(&line, &line_n, fileA) < 0) {
            fprintf(stderr, "Error reading matrix\n");
            fclose(fileA);
            MPI_Finalize();
            return 1;
        }
        n = get_number_of_cols(line);
        free(line);
        if (n % size_sqrt != 0) {
            fprintf(stderr, "Matrix size should be dividable by %d but is %d\n", size_sqrt, n);
            fclose(fileA);
            MPI_Finalize();
            return 1;
        }
        sizePerProc = n / size_sqrt;

        rewind(fileA);
    }
    double* matrixA = read_submatrix(fileA, n, sizePerProc, myJ, k);
    fclose(fileA);

    FILE* fileB = fopen(argv[2], "r");
    if (fileB == NULL) {
        fprintf(stderr, "File not found: %s\n", argv[2]);
        MPI_Finalize();
        return 1;
    }
    double* matrixB = read_submatrix(fileB, n, sizePerProc, k, myI);
    fclose(fileB);
    MPI_Barrier(MPI_COMM_WORLD);

    if (rank == 0) {
        printf("Loading matrix %dx%d takes %.6f\n", n, n, MPI_Wtime()-startTime);
    }

    double calcStartTime = MPI_Wtime();

    int left = (myI - 1 + size_sqrt) % size_sqrt + myJ * size_sqrt;
    int top = myI + ((myJ - 1 + size_sqrt) % size_sqrt) * size_sqrt;

    int right = (myI + 1) % size_sqrt + myJ * size_sqrt;
    int bottom = myI + ((myJ + 1) % size_sqrt) * size_sqrt;

    double *recvA = alloc_matrix(sizePerProc);
    double *recvB = alloc_matrix(sizePerProc);
    MPI_Request reqs[4];
    int nn = sizePerProc * sizePerProc;

    double* matrixC = alloc_matrix(sizePerProc);
    for (int i = 1; i <= size_sqrt; ++i) {
        double iterationStartTime = MPI_Wtime();
        if (i < size_sqrt) {
            MPI_Irecv(recvA, nn, MPI_DOUBLE, right, 0, MPI_COMM_WORLD, &reqs[0]);
            MPI_Irecv(recvB, nn, MPI_DOUBLE, bottom, 1, MPI_COMM_WORLD, &reqs[1]);

            MPI_Isend(matrixA, nn, MPI_DOUBLE, left, 0, MPI_COMM_WORLD, &reqs[2]); // to left
            MPI_Isend(matrixB, nn, MPI_DOUBLE, top, 1, MPI_COMM_WORLD, &reqs[3]); // to up
        }

#pragma omp parallel
#pragma omp master
        add_multiply(matrixC, matrixA, matrixB, sizePerProc);

        if (i < size_sqrt) {
            MPI_Waitall(4, reqs, MPI_STATUSES_IGNORE);
            swap(&matrixA, &recvA);
            swap(&matrixB, &recvB);
        }

        printf("Proc-%d finished iteration %d of %d after %.6lf\n", rank, i, size_sqrt, MPI_Wtime() - iterationStartTime);
        MPI_Barrier(MPI_COMM_WORLD);
        if (rank == 0) {
            printf("Iteration %d of %d takes %.6f\n", i, size_sqrt, MPI_Wtime()-iterationStartTime);
        }
    }

    if (rank == 0) {
        printf("Multiplication takes %.6f\n", MPI_Wtime() - calcStartTime);
    }

    int len = strlen(argv[3]);
    if (len > 0) {
        double printStartTime = MPI_Wtime();
        if (strcmp(argv[3], "-") == 0) {
            for (int i = 0; i < size; ++i) {
                if (i == rank) {
                    printf("* Proc-%d:\n", rank);
                    print_matrix(stdout, matrixC, sizePerProc);
                    fflush(stdout);
                }
                MPI_Barrier(MPI_COMM_WORLD);
            }
        } else {
            len = len + ceil(log(size)/log(10)) + 1;
            char* filename = malloc(len);
            snprintf(filename, len, argv[3], rank);
            FILE *fileC = fopen(filename, "w");
            print_matrix(fileC, matrixC, sizePerProc);
            fclose(fileC);
        }
        MPI_Barrier(MPI_COMM_WORLD);
        if (rank == 0) {
            printf("Print output takes %.6f\n", MPI_Wtime() - printStartTime);
        }
    } else {
        if (rank == 0) {
            printf("Writing output skipped\n");
        }
    }

    free(recvB);
    free(recvA);
    free(matrixC);
    free(matrixB);
    free(matrixA);

    if (rank == 0) {
        printf("Total execution time: %.6f\n", MPI_Wtime() - startTime);
    }

    MPI_Finalize();
    return 0;
}
