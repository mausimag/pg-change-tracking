set terminal pngcairo size 1000,700 font ',11'
set output outfile
set datafile separator '\t'
set multiplot layout 2,1 title 'Change tracking benchmark'
set key top left
set grid ytics

set title 'Throughput'
set ylabel 'Transactions per second'
set xlabel 'Concurrent clients'
set style data linespoints
plot datafile using 1:2 title 'capture off', \
     '' using 1:3 title 'capture on'

set title 'Average latency'
set ylabel 'Milliseconds'
set xlabel 'Concurrent clients'
plot datafile using 1:4 title 'capture off', \
     '' using 1:5 title 'capture on'

unset multiplot
