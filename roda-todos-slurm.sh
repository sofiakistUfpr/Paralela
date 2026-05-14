#!/bin/bash

echo "USAGE: ./roda-todos-slurm.sh"
echo "$0 rodando no host `hostname`"

echo "$0 rodando no host `hostname`" > saida-slurm.txt

echo "SLURM_JOB_NAME: $SLURM_JOB_NAME" | tee -a saida-slurm.txt
echo "SLURM_NODELIST: $SLURM_NODELIST" | tee -a saida-slurm.txt
echo "SLURM_JOB_NODELIST: $SLURM_JOB_NODELIST" | tee -a saida-slurm.txt
echo "SLURM_JOB_CPUS_PER_NODE: $SLURM_JOB_CPUS_PER_NODE" | tee -a saida-slurm.txt

make

mkdir -p resultados

NR=10
NPIVOTS=1024

for NELEMENTS in 4000000 8000000 16000000
do
    for NBINS in 8 32
    do
        for NTHREADS in 1 2 3 4 5 6 7 8
        do
            echo "-----------------------" | tee -a saida-slurm.txt
            echo "Executando: NELEMENTS=$NELEMENTS NBINS=$NBINS THREADS=$NTHREADS sem -tb2" | tee -a saida-slurm.txt
            ./parallel-histo $NELEMENTS $NPIVOTS $NBINS $NTHREADS $NR | tee -a resultados/saida_random_slurm.txt

            echo "-----------------------" | tee -a saida-slurm.txt
            echo "Executando: NELEMENTS=$NELEMENTS NBINS=$NBINS THREADS=$NTHREADS com -tb2" | tee -a saida-slurm.txt
            ./parallel-histo $NELEMENTS $NPIVOTS $NBINS $NTHREADS $NR -tb2 | tee -a resultados/saida_tb2_slurm.txt
        done
    done
done

echo "O tempo total dessa shell foi de $SECONDS segundos" | tee -a saida-slurm.txt

echo "SLURM_JOB_NAME: $SLURM_JOB_NAME" | tee -a saida-slurm.txt
echo "SLURM_NODELIST: $SLURM_NODELIST" | tee -a saida-slurm.txt
echo "SLURM_JOB_NODELIST: $SLURM_JOB_NODELIST" | tee -a saida-slurm.txt
echo "SLURM_JOB_CPUS_PER_NODE: $SLURM_JOB_CPUS_PER_NODE" | tee -a saida-slurm.txt

squeue -j $SLURM_JOBID | tee -a saida-slurm.txt