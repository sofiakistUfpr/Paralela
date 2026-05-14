#define _POSIX_C_SOURCE 200112L
#include <stdio.h>
#include <pthread.h>
#include <unistd.h>
#include <sys/syscall.h>
#include <errno.h>
#include <sys/time.h>
#include <stdlib.h>
#include <string.h>
#include <limits.h>

#include "chrono.c"

// Histograma paralelo com Pthreads usando pool de threads
// Trabalho 1 - CI1316

#define DEBUG 0
// #define DEBUG 1
#define MAX_THREADS 64
#define LOOP_COUNT 1

static const long long *g_data = NULL;
static const long long *g_limits = NULL;
static long long g_nelements = 0;
static int g_nbins = 0;
static int g_nthreads = 0;

static long long *g_private_hists = NULL;

static pthread_t histogram_Thread[MAX_THREADS];
static int histogram_thread_id[MAX_THREADS];
static pthread_barrier_t histogram_barrier;

int min(int a, int b)
{
    if (a < b)
        return a;
    else
        return b;
}

static inline unsigned long long rand63(void)
{
    return ((unsigned long long)(unsigned)rand()) | ((unsigned long long)(unsigned)rand() << 21) | ((unsigned long long)(unsigned)rand() << 42);
}

static inline long long rand64(void)
{
    union
    {
        unsigned long long u;
        long long s;
    } x;

    x.u = ((unsigned long long)(unsigned)rand() << 49) | ((unsigned long long)(unsigned)rand() << 34) | ((unsigned long long)(unsigned)rand() << 19) | ((unsigned long long)(unsigned)rand() << 4) | ((unsigned long long)(unsigned)rand() & 0xF);

    return x.s;
}

static int cmp_long_long(const void *a, const void *b)
{
    long long x = *(const long long *)a;
    long long y = *(const long long *)b;

    if (x < y)
        return -1;
    if (x > y)
        return 1;
    return 0;
}

static inline void ll_swap(long long *a, long long *b)
{
    long long tmp = *a;
    *a = *b;
    *b = tmp;
}

static void evict_cache(char *buffer, size_t size)
{
    volatile char sink = 0;

    for (size_t i = 0; i < size; i += 64)
    {
        sink ^= buffer[i];
    }

    (void)sink;
}

static void gen_test_data_balanced2(long long *data,
                                    long long nelements,
                                    int nbins)
{
    if (nelements <= 0 || nbins <= 0)
        return;

    /* 1. Fill with 0, 1, 2, ..., nelements-1 */
    for (long long i = 0; i < nelements; i++)
        data[i] = i;

    /* 2. Fisher-Yates shuffle */
    for (long long i = nelements - 1; i > 0; i--)
    {
        long long j = (long long)(rand63() % (unsigned long long)(i + 1));
        ll_swap(&data[i], &data[j]);
    }

    /* 3. Change each value of the input to be in [0, nbins) */
    for (long long i = 0; i < nelements; i++)
        data[i] %= nbins;
}

static int find_bin(long long v, const long long *limits, int nbins)
{
    int left = 0;
    int right = nbins - 1;

    while (left <= right)
    {
        int mid = left + (right - left) / 2;

        if (v < limits[mid])
        {
            right = mid - 1;
        }
        else if (mid < nbins - 1 && v >= limits[mid + 1])
        {
            left = mid + 1;
        }
        else
        {
            return mid;
        }
    }

    return nbins - 1;
}

static void histogram_serial(
    const long long *data,
    long long nelements,
    const long long *limits,
    int nbins,
    long long *hist)
{
    for (int b = 0; b < nbins; b++)
    {
        hist[b] = 0;
    }

    for (long long i = 0; i < nelements; i++)
    {
        int b = find_bin(data[i], limits, nbins);
        hist[b]++;
    }
}

static void *histogram_worker(void *ptr)
{
    int my_id = *((int *)ptr);

    while (1)
    {
        pthread_barrier_wait(&histogram_barrier);

        long long chunk = (g_nelements + g_nthreads - 1) / g_nthreads;
        long long first = my_id * chunk;
        long long last = first + chunk;

        if (last > g_nelements)
        {
            last = g_nelements;
        }

        long long *my_hist = &g_private_hists[my_id * g_nbins];

        for (int b = 0; b < g_nbins; b++)
        {
            my_hist[b] = 0;
        }

        for (long long i = first; i < last; i++)
        {
            int b = find_bin(g_data[i], g_limits, g_nbins);
            my_hist[b]++;
        }

        pthread_barrier_wait(&histogram_barrier);

        if (my_id == 0)
        {
            return NULL;
        }
    }

    return NULL;
}

static int verify_histogram(
    const long long *data,
    long long nelements,
    const long long *limits,
    int nbins,
    const long long *hist_1thr,
    const long long *hist_nthr)
{
    /* Stage 1: 1-thread vs N-thread */
    int s1_ok = 1;
    for (int b = 0; b < nbins; b++)
    {
        if (hist_1thr[b] != hist_nthr[b])
        {
            fprintf(stderr,
                    "  VERIFY FAIL stage1: bin %d  1thr=%lld  Nthr=%lld\n",
                    b, hist_1thr[b], hist_nthr[b]);
            s1_ok = 0;
        }
    }
    if (!s1_ok)
        return 0;

    /* Stage 2: serial recount vs hist_nthr
     * Uses a simple linear scan: walk limits[] left to right.
     * Completely independent of find_bin and the thread pool.         */
    long long *recount = (long long *)calloc(nbins, sizeof(long long));
    if (!recount)
    {
        perror("calloc recount");
        return 0;
    }

    for (long long i = 0; i < nelements; i++)
    {
        long long v = data[i];
        int b = 0;
        /* Linear scan: find rightmost bin whose left edge <= v */
        while (b < nbins - 1 && v >= limits[b + 1])
            b++;
        recount[b]++;
    }

    int s2_ok = 1;
    for (int b = 0; b < nbins; b++)
    {
        if (recount[b] != hist_nthr[b])
        {
            fprintf(stderr,
                    "  VERIFY FAIL stage2: bin %d  recount=%lld  Nthr=%lld\n",
                    b, recount[b], hist_nthr[b]);
            s2_ok = 0;
        }
    }
    free(recount);
    if (!s2_ok)
        return 0;

    /* Stage 3: invariant — sum of bins == nelements */
    long long total = 0;
    for (int b = 0; b < nbins; b++)
        total += hist_nthr[b];
    if (total != nelements)
    {
        fprintf(stderr,
                "  VERIFY FAIL stage3: sum=%lld expected=%lld\n",
                total, nelements);
        return 0;
    }

    return 1; /* all stages passed */
}

static void build_limits(
    const long long *Input,
    long long n,
    int npivots,
    int nbins,
    long long *pivots,
    long long *limits)
{
    long long stride = n / npivots;

    limits[0] = LLONG_MIN;
    limits[nbins] = LLONG_MAX;

    for (int i = 0; i < npivots; i++)
    {
        long long jitter = 0;

        if (stride > 0)
        {
            jitter = (long long)(rand63() % (unsigned long long)stride);
        }

        long long index = ((long long)i * stride) + jitter;

        if (index >= n)
        {
            index = n - 1;
        }

        pivots[i] = Input[index];
    }

    qsort(pivots, npivots, sizeof(long long), cmp_long_long);

    for (int j = 1; j <= nbins - 1; j++)
    {
        int pidx = j * (npivots - 1) / nbins;
        limits[j] = pivots[pidx];
    }

    for (int k = 1; k <= nbins - 1; k++)
    {
        if (limits[k] <= limits[k - 1])
        {
            if (limits[k - 1] < LLONG_MAX - 1)
            {
                limits[k] = limits[k - 1] + 1;
            }
            else
            {
                limits[k] = limits[k - 1];
            }
        }
    }
}

int parallel_histogram(
    const long long *data,
    long long nelements,
    const long long *limits,
    int nbins,
    long long *hist,
    int nthreads)
{
    static int initialized = 0;
    static int initialized_threads = 0;

    if (nthreads == 1)
    {
        histogram_serial(data, nelements, limits, nbins, hist);
        return 0;
    }

    g_data = data;
    g_nelements = nelements;
    g_limits = limits;
    g_nbins = nbins;
    g_nthreads = nthreads;

    g_private_hists = calloc((size_t)nthreads * nbins, sizeof(long long));
    if (!g_private_hists)
    {
        perror("calloc g_private_hists");
        return -1;
    }

    if (!initialized)
    {
        pthread_barrier_init(&histogram_barrier, NULL, nthreads);

        histogram_thread_id[0] = 0;

        for (int i = 1; i < nthreads; i++)
        {
            histogram_thread_id[i] = i;
            pthread_create(
                &histogram_Thread[i],
                NULL,
                histogram_worker,
                &histogram_thread_id[i]);
        }

        initialized_threads = nthreads;
        initialized = 1;
    }

    if (initialized_threads != nthreads)
    {
        fprintf(stderr, "Erro: nthreads mudou depois da inicializacao do pool\n");
        free(g_private_hists);
        g_private_hists = NULL;
        return -1;
    }

    histogram_worker(&histogram_thread_id[0]);

    for (int b = 0; b < nbins; b++)
    {
        hist[b] = 0;
    }

    for (int t = 0; t < nthreads; t++)
    {
        long long *my_hist = &g_private_hists[t * nbins];

        for (int b = 0; b < nbins; b++)
        {
            hist[b] += my_hist[b];
        }
    }

    free(g_private_hists);
    g_private_hists = NULL;

    return 0;
}

int main(int argc, char *argv[])
{
    long long nelements;
    int npivots;
    int nbins;
    int nthreads;
    int nr;
    int use_tb2 = 0;

    if (argc != 6 && argc != 7)
    {
        printf("usage: %s <nelements> <npivots> <nbins> <nthreads> <nr> [-tb2]\n", argv[0]);
        return 1;
    }

    nelements = atoll(argv[1]);
    npivots = atoi(argv[2]);
    nbins = atoi(argv[3]);
    nthreads = atoi(argv[4]);
    nr = atoi(argv[5]);

    if (argc == 7)
    {
        if (strcmp(argv[6], "-tb2") == 0)
        {
            use_tb2 = 1;
        }
        else
        {
            printf("Opcao invalida: %s\n", argv[6]);
            return 1;
        }
    }

    if (nelements <= 0)
    {
        printf("Erro: nelements deve ser > 0\n");
        return 1;
    }

    if (npivots < 2)
    {
        printf("Erro: npivots deve ser >= 2\n");
        return 1;
    }

    if (nbins < 1)
    {
        printf("Erro: nbins deve ser >= 1\n");
        return 1;
    }

    if (npivots < nbins)
    {
        printf("Erro: npivots deve ser >= nbins\n");
        return 1;
    }

    if (npivots > nelements)
    {
        printf("Erro: npivots deve ser <= nelements\n");
        return 1;
    }

    if (nthreads < 1 || nthreads > MAX_THREADS)
    {
        printf("Erro: nthreads deve estar entre 1 e %d\n", MAX_THREADS);
        return 1;
    }

    if (nr < 1)
    {
        printf("Erro: nr deve ser >= 1\n");
        return 1;
    }

    long long *data = malloc(nelements * sizeof(long long));
    long long *data2 = malloc(nelements * sizeof(long long));
    long long *pivots = malloc(npivots * sizeof(long long));
    long long *limits = malloc((nbins + 1) * sizeof(long long));

    size_t llc_size = 6 * 1024 * 1024;
    size_t eviction_size = 3 * llc_size;

    char *eviction_buffer = malloc(eviction_size);
    long long *hist_1thr = calloc(nbins, sizeof(long long));

    long long *hist_nthr = calloc(nbins, sizeof(long long));

    if (!data || !data2 || !pivots || !limits || !eviction_buffer || !hist_1thr || !hist_nthr)
    {
        fprintf(stderr, "Erro de alocacao de memoria\n");
        free(data);
        free(data2);
        free(pivots);
        free(limits);
        free(eviction_buffer);
        free(hist_1thr);
        free(hist_nthr);
        return 1;
    }

    memset(eviction_buffer, 1, eviction_size);

    double sum_build = 0.0;
    double sum_1thr = 0.0;
    double sum_nthr = 0.0;
    int overall_ok = 1;

    printf("=== Parallel Histogram — Scalability Test (Persistent Thread Pool) ===\n");
    printf("  Elements : %lld  |  Pivots : %d  |  Bins : %d  |  Threads : %d  |  Rounds : %d  |  Input : %s\n",
           nelements,
           npivots,
           nbins,
           nthreads,
           nr,
           use_tb2 ? "uniform random in [0,nbins) (-tb2)" : "uniform random long long");

    printf("  LLC size : 6 MiB  |  Eviction buffer : 18 MiB\n\n");

    for (int r = 1; r <= nr; r++)
    {

        if (use_tb2)
        {
            gen_test_data_balanced2(data, nelements, nbins);
        }
        else
        {
            for (long long i = 0; i < nelements; i++)
            {
                data[i] = rand64();
            }
        }

        memcpy(data2, data, nelements * sizeof(long long));

        chronometer_t build_time;
        chronometer_t hist_1_time;
        chronometer_t hist_n_time;

        chrono_reset(&build_time);
        chrono_start(&build_time);

        build_limits(data, nelements, npivots, nbins, pivots, limits);

        chrono_stop(&build_time);

        evict_cache(eviction_buffer, eviction_size);

        chrono_reset(&hist_1_time);
        chrono_start(&hist_1_time);

        histogram_serial(data, nelements, limits, nbins, hist_1thr);

        chrono_stop(&hist_1_time);

        evict_cache(eviction_buffer, eviction_size);

        chrono_reset(&hist_n_time);
        chrono_start(&hist_n_time);

        int ret = parallel_histogram(data2, nelements, limits, nbins, hist_nthr, nthreads);

        chrono_stop(&hist_n_time);

        int ok = 0;

        if (ret == 0)
        {
            ok = verify_histogram(data2, nelements, limits, nbins, hist_1thr, hist_nthr);
        }

        if (r == 1)
        {
            printf("\n  --- Round 1: first 8 partitions ---\n");
            printf("   Bin  ;          Lo (inclusive)  ;          Hi (exclusive)  ;         Count\n");

            int show_bins = nbins < 8 ? nbins : 8;

            for (int b = 0; b < show_bins; b++)
            {
                printf("  %4d  ;  %22lld  ;  %22lld  ;  %12lld\n",
                       b,
                       limits[b],
                       limits[b + 1],
                       hist_nthr[b]);
            }

            if (nbins > 8)
            {
                printf("  ... (%d more bins not shown)\n", nbins - 8);
            }

            printf("\n");
            printf("  Round ;  T(bl_ser) s ;  T(1 thr) s ;  T(N thr) s ;  Speedup ; OK?\n");
            printf("  ----- ;------------ ;------------ ;------------ ;---------- ; ----\n");
        }

        if (!ok)
        {
            overall_ok = 0;
        }

        double t_build = (double)chrono_gettotal(&build_time) / 1000000000.0;
        double t_1thr = (double)chrono_gettotal(&hist_1_time) / 1000000000.0;
        double t_nthr = (double)chrono_gettotal(&hist_n_time) / 1000000000.0;

        double speedup = t_1thr / t_nthr;

        sum_build += t_build;
        sum_1thr += t_1thr;
        sum_nthr += t_nthr;

        printf("  %-5d ; %12.6f ; %12.6f ; %12.6f ; %8.3f ; %s\n",
               r,
               t_build,
               t_1thr,
               t_nthr,
               speedup,
               ok ? "OK" : "FAIL");
    }

    double avg_build = sum_build / nr;
    double avg_1thr = sum_1thr / nr;
    double avg_nthr = sum_nthr / nr;
    double avg_speedup = avg_1thr / avg_nthr;
    double efficiency = (avg_speedup / nthreads) * 100.0;

    double meps_1thr = ((double)nelements / avg_1thr) / 1000000.0;
    double meps_nthr = ((double)nelements / avg_nthr) / 1000000.0;

    printf("  ----- ;------------ ;------------ ;------------ ;---------- ; ----\n");
    printf("  AVG   ; %12.6f ; %12.6f ; %12.6f ; %8.3f ; %s\n",
           avg_build,
           avg_1thr,
           avg_nthr,
           avg_speedup,
           overall_ok ? "OK" : "FAIL");

    printf("\n=== Summary ===\n");
    printf("Avg build_limits serial   : %.6f ; s   ; %5.1f%% ; of T(1 thr) | %5.1f%% ; of T(N thr)\n",
           avg_build,
           (avg_build / avg_1thr) * 100.0,
           (avg_build / avg_nthr) * 100.0);
    printf("Avg time  (1 thread )     : %.6f ; s   ; %.2f ; MEPS\n", avg_1thr, meps_1thr);
    printf("Avg time  (%d threads)    : %.6f ; s   ; %.2f ; MEPS\n", nthreads, avg_nthr, meps_nthr);
    printf("Avg histogram speedup     : %.3fx\n", avg_speedup);
    printf("\n  Parallel efficiency:\n");
    printf("    with nthreads   (%2d) : %5.1f%%\n", nthreads, efficiency);
    printf("Overall correctness       : %s\n", overall_ok ? "PASS" : "FAIL");

    free(data);
    free(data2);
    free(pivots);
    free(limits);
    free(eviction_buffer);
    free(hist_1thr);
    free(hist_nthr);

    return 0;
}
