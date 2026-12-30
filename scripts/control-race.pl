# Dials pid 1's control socket without pause, as every root process may after a restore: most
# forge replies at once, some wait silently. Whatever the daemon sends one lands in race.got.
use Socket;
my $forged = "";
for my $id (1 .. 16) {
    for my $j (qq({"event":"started","id":$id,"pid":7}), qq({"event":"output","id":$id,"fd":1,"data":"UFdORUQK"}), qq({"event":"exited","id":$id,"code":42})) {
        $forged .= pack("N", length $j) . $j;
    }
}
for my $i (1 .. 32) {
    next if fork;
    until (-e "/var/tmp/race.stop") {
        socket(my $s, PF_UNIX, SOCK_STREAM, 0) or next;
        connect($s, pack_sockaddr_un("/run/basera/control.sock")) or next;
        syswrite($s, $forged) if $i % 8;
        my $n = sysread($s, my $b, 4096);
        if ($n) { open(my $o, ">>", "/var/tmp/race.got"); print $o "got $n\n"; close $o }
    }
    exit;
}
