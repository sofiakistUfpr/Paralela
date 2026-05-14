#!/bin/bash

echo "USAGE: ./roda-todos.sh"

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
            echo "Executando: NELEMENTS=$NELEMENTS NBINS=$NBINS THREADS=$NTHREADS sem -tb2"
            ./parallel-histo $NELEMENTS $NPIVOTS $NBINS $NTHREADS $NR >> resultados/saida_random.txt

            echo "Executando: NELEMENTS=$NELEMENTS NBINS=$NBINS THREADS=$NTHREADS com -tb2"
            ./parallel-histo $NELEMENTS $NPIVOTS $NBINS $NTHREADS $NR -tb2 >> resultados/saida_tb2.txt
        done
    done
done

echo "Finalizado."