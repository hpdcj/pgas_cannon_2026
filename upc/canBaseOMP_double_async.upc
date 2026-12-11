#include <upc_relaxed.h>
#include <stdio.h>
#include <math.h>
#include <time.h>
#include <omp.h>

int N;
int blC;
int n;
int nn;

strict shared [] double * strict shared *shared_A;
strict shared [] double * strict shared *shared_B;

void readM(char *filename, double *dest, int threadId);
void saveM(char *filename, double *dest);

void moveBefore(int myI, int myJ, double *A, double *B);

void cannon(int myI, int myJ, double *A, double *B, double *C);

int main(int argc, char *argv[])
{
    if (argc != 5) {
        fprintf(stderr, "Usage:\n\t%s <size> <input-A.txt> <input-B.txt> <output-dir>\n", argv[0]);
        return 1;
    }
    N = atoi(argv[1]);
    char* inputA = argv[2];
    char* inputB = argv[3];
    char* outputDir = argv[4];blC = (int)sqrt(THREADS);


    struct timespec global_start;
    clock_gettime(CLOCK_MONOTONIC, &global_start);

    blC = (int)sqrt(THREADS);
    n = N / blC;
    nn = n * n;

    int myI = MYTHREAD / blC;
    int myJ = MYTHREAD % blC;

    //------------------------------//
    //DEKLARACJA DYNAMICZNYCH TABLIC//
    //------------------------------//
    shared_A = (strict shared [] double * strict shared *) upc_all_alloc(THREADS, sizeof(strict shared [] double *));
    shared_A[MYTHREAD] = (strict shared [] double *) upc_alloc(nn * sizeof(double));

    shared_B = (strict shared [] double * strict shared *) upc_all_alloc(THREADS, sizeof(strict shared [] double *));
    shared_B[MYTHREAD] = (strict shared [] double *) upc_alloc(nn * sizeof(double));

    double* A = (double *)malloc(nn * sizeof(double));
    double* B = (double *)malloc(nn * sizeof(double));
    double* C = (double *)calloc(nn, sizeof(double));

    //--------------------------------------//
    //         Czytanie danych              //
    //--------------------------------------//
    readM(inputA, A, MYTHREAD);
    readM(inputB, B, MYTHREAD);

    upc_barrier;
    moveBefore(myI, myJ, A, B);

    upc_barrier;
    struct timespec start;
    clock_gettime(CLOCK_MONOTONIC, &start);

    #pragma omp parallel
    #pragma omp master
    cannon(myI, myJ, A, B, C);

    struct timespec stop;
    clock_gettime(CLOCK_MONOTONIC, &stop);

    long long ansTime = (stop.tv_sec - start.tv_sec) * 1000000000LL + (stop.tv_nsec - start.tv_nsec);
    printf("[%d] TIME %lf\n", MYTHREAD, ansTime/1e9);

    upc_barrier;
    struct timespec write_start;
    clock_gettime(CLOCK_MONOTONIC, &write_start);

    //Zapisywanie
    if (outputDir[0] == 0) {
        if (MYTHREAD == 0) {
            printf("Writing output skipped\n");
        }
    } else {
        char filename[PATH_MAX];
        snprintf(filename, sizeof(filename), "%s/C_%d.txt", outputDir, MYTHREAD);
        saveM(filename, C);
    }

    //Wyniki

    if (MYTHREAD == 0)
    {
        struct timespec global_stop;
        clock_gettime(CLOCK_MONOTONIC, &global_stop);
        long long readTime = (start.tv_sec - global_start.tv_sec) * 1000000000LL + (start.tv_nsec - global_start.tv_nsec);
        long long multiTime = (write_start.tv_sec - start.tv_sec) * 1000000000LL + (write_start.tv_nsec - start.tv_nsec);
        long long writeTime = (global_stop.tv_sec - write_start.tv_sec) * 1000000000LL + (global_stop.tv_nsec - write_start.tv_nsec);
        long long totalTime = (global_stop.tv_sec - global_start.tv_sec) * 1000000000LL + (global_stop.tv_nsec - global_start.tv_nsec);
        printf("Total:\t%d\t%d\t%d\t%lf\t%lf\t%lf\t%lf\n", N, THREADS, omp_get_max_threads(), readTime/1e9, multiTime/1e9, writeTime/1e9, totalTime/1e9);
    }

    //------------------------------//
    //ZWALNIANIE DYNAMICZNYCH TABLIC//
    //------------------------------//
    upc_barrier;

    free(A);
    free(B);
    free(C);

    upc_free((shared void *) shared_A[MYTHREAD]);
    upc_free((shared void *) shared_B[MYTHREAD]);
    //upc_barrier;
    if (MYTHREAD == 0) {
        upc_free((shared void *) shared_A);
        upc_free((shared void *) shared_B);
    }

    return 0;
}
//----------------------------------------//
//----------------------------------------//

void readM(char *filename, double *dest, int threadId)
{
    FILE *f = fopen(filename, "r");
    if(f == NULL) {
        printf("Cannot open file for reading: %s!\n", filename);
        exit(2);
    }
    double dTmp;

    // skip first threadId/blC lines:
    int skipLines = n*(threadId/blC);
    for (int i=0; i<skipLines; ++i) {
        for (int j=0; j<N; ++j) fscanf(f, "%lf", &dTmp);
    }

    int skipBef = n * (threadId % blC);
    int skipAft = N - (skipBef+n);
    int idx = 0;
    for(int i = 0; i < n; i++) {
        for (int j=0; j<skipBef; ++j) fscanf(f, "%lf", &dTmp);
        for (int j=0; j<n; ++j) fscanf(f, "%lf", &dest[idx++]);
        for (int j=0; j<skipAft; ++j) fscanf(f, "%lf", &dTmp);
    }

    fclose(f);
}

void saveM(char *filename, double *dest)
{
    FILE *f;
    int s = n * n;

    if((f = fopen(filename, "w")) == NULL)
    {
        printf("Cannot open file for writing: %s!\n", filename);
        exit(2);
    }

    int j = 0;
    for(int i = 0; i < s; i++, j++)
    {
        if(j == n)
        {
            fprintf(f, "\n");
            j = 0;
        }
        fprintf(f, "%lf ", dest[i]);
    }
    fclose(f);
}

//----------------------------------------//

void moveBefore(int myI, int myJ, double *A, double *B)
{
    int k = (myJ + myI) % blC;
    int destA = myI * blC + k;
    int destB = k * blC + myJ;

    upc_barrier;
    //Wysyłam
    upc_memput((shared void *) shared_A[destA], (void *) A, sizeof(double) * nn);
    upc_memput((shared void *) shared_B[destB], (void *) B, sizeof(double) * nn);

    upc_barrier;

    //Odbieram
//    upc_memget((void*)A, (shared void*)shared_A[MYTHREAD], sizeof(double) * nn);
//    upc_memget((void*)B, (shared void*)shared_B[MYTHREAD], sizeof(double) * nn);
    memcpy(A, (double *) shared_A[MYTHREAD], sizeof(double) * nn);
    memcpy(B, (double *) shared_B[MYTHREAD], sizeof(double) * nn);
}

//----------------------------------------//

void multiplyOmpTask(int i, double *A, double *B, double *C)
{
    for(int y = 0; y < n; y++)
    {
        long Aiy = A[i*n+y];
        for(int j = 0; j < n; j++) 
        {
            C[i*n+j] += Aiy * B[y*n+j];
        }
    }
}

void multiplyOmp(double *A, double *B, double *C)
{
    for(int i = 0; i < n; i++) 
    {
        #pragma omp task firstprivate(i) shared(C)
        multiplyOmpTask(i, A, B, C);
    }
    #pragma omp taskwait
}

void cannon(int myI, int myJ, double *A, double *B, double *C)
{
    int destA = myI * blC + ((myJ - 1 + blC) % blC);
    int destB = ((myI - 1 + blC) % blC) * blC + myJ;

    for(int p = 1; p <= blC; p++)
    {
        if (p < blC)
        {
            upc_memput_nbi((shared void *) shared_A[destA], (void *) A, sizeof(double) * nn);
            upc_memput_nbi((shared void *) shared_B[destB], (void *) B, sizeof(double) * nn);
        }

        multiplyOmp(A, B, C);

        if (p < blC)
        {
            upc_synci();
//            upc_memget_nbi((void*)A, (shared void*)&shared_A[0][MYTHREAD], sizeof(double) * nn);
//            upc_memget_nbi((void*)B, (shared void*)&shared_B[0][MYTHREAD], sizeof(double) * nn);
            memcpy(A, (double *) shared_A[MYTHREAD], sizeof(double) * nn);
            memcpy(B, (double *) shared_B[MYTHREAD], sizeof(double) * nn);
//            upc_synci();
        }
        upc_barrier;
    }
}
