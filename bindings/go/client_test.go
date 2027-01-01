package meshcore

import (
 "context"
 "errors"
 "os"
 "os/exec"
 "path/filepath"
 "testing"
 "time"
 "syscall"
)

// Real optional executable integration, never a fake fleet acceptance claim.
func TestRealCoreSingleton(t *testing.T) {
 binary:=os.Getenv("MESH_CORE_TEST_BINARY")
 if binary=="" { t.Skip("real Rust binary not supplied") }
 directory,err:=os.MkdirTemp(os.Getenv("TMPDIR"),"g");if err!=nil{t.Fatal(err)}
 defer os.RemoveAll(directory)
 socket:=filepath.Join(directory,"s")
 if len(socket)>=104{t.Fatal("private socket path too long")}
 command:=exec.Command(binary,"--socket",socket)
 if err=command.Start();err!=nil{t.Fatal(err)}
 done:=make(chan error,1)
 go func(){done<-command.Wait()}()
 stopped:=false
 var stopError error
 stop:=func()error {
  if stopped{return stopError}
  stopped=true
  select {case stopError=<-done:return stopError;default:}
  command.Process.Signal(syscall.SIGTERM)
  select {
  case stopError=<-done:return stopError
  case <-time.After(2*time.Second):
   command.Process.Kill()
   select {case <-done:stopError=errors.New("core required forced cleanup");case <-time.After(2*time.Second):stopError=errors.New("core cleanup unverified")}
   return stopError
  }
 }
 defer func(){if err:=stop();err!=nil{t.Error(err)}}()
 for i:=0;i<40;i++ {if _,err=os.Lstat(socket);err==nil{break};time.Sleep(25*time.Millisecond)}
 client,err:=New(socket);if err!=nil{t.Fatal(err)}
 requestID:="go-exact-id"
 route,err:=client.Normalize(context.Background(),RouteInput{LocalHostID:"a",Hosts:"local",RequestID:&requestID})
 if err!=nil{t.Fatal(err)}
 if route.RequestID!=requestID||len(route.Hosts)!=1||route.Hosts[0]!="a"{t.Fatal("nil-peer local route contract lost")}
 if _,err=client.Normalize(context.Background(),RouteInput{LocalHostID:"other",Hosts:"a"});err==nil{t.Fatal("topology leaked across calls")}
 placement := PlaceInput{Task:TaskSpec{TaskID:"stable", Class:"embed:bge-m3", Limits:Limits{DeadlineS:30,MaxAttempts:2}},
  Nodes:[]PlacementNode{{NodeID:"local"},{NodeID:"remote"}}, HopInfo:HopInfo{LocalHostID:"local",HopCount:1}, FailedNodes:[]string{"local"}}
 result,err:=client.Place(context.Background(),placement)
 if err!=nil || len(result.Ranked)!=1 || result.Next==nil || result.Next.TaskID!="stable" || result.Next.NodeID!="local"{t.Fatalf("unexpected placement %+v, %v",result,err)}
 if err=stop();err!=nil{t.Fatal(err)}
 if _,err=client.Place(context.Background(),placement);err==nil{t.Fatal("placement succeeded without core")}
 if _,err=os.Lstat(socket);!os.IsNotExist(err){t.Fatal("owned socket not removed on stop")}
}

func TestOptionalMeshAbsent(t *testing.T) {
    endpoint, err := LocalEndpoint(t.TempDir())
    if err != nil { t.Fatal(err) }
    client, err := New(endpoint)
    if err != nil { t.Fatal(err) }
    ctx := context.Background()
    state, err := client.Status(ctx)
    if state != nil || err != nil { t.Fatalf("unavailable status: %v, %v", state, err) }
    if _, err := client.Send(ctx, SendRequest{TaskID:"id"}); err == nil { t.Fatal("missing daemon acknowledged send") }
    if err := client.Withdraw(ctx, time.Second); err == nil { t.Fatal("missing daemon acknowledged withdrawal") }
    if err := client.Ready(ctx, time.Second, time.Minute); err == nil { t.Fatal("missing daemon acknowledged readiness") }
}
