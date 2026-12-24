# small loops of the kind where Loop Strength Reduction could matter; minimum time of many runs, in microseconds
using Random; Random.seed!(1)
const n=1000; const N=120
x=rand(n); y=rand(n); A=rand(N,N); B=rand(N,N); C=zeros(N,N); I1=rand(1:n,n); s=String(rand('a':'z',n)); v=rand(Int,n); T3=rand(30,30,30); by=rand(UInt8,n)
colptr=collect(1:5:5n+1); rowval=rand(1:n,5n); nz=rand(5n); st=[(rand(),rand(Int32),rand()) for _ in 1:n]
sumb(x)=(s=0.0; for i in eachindex(x); s+=x[i]; end; s)
sumib(x)=(s=0.0; @inbounds @simd for i in eachindex(x); s+=x[i]; end; s)
axpy!(y,a,x)=(for i in eachindex(x,y); y[i]+=a*x[i]; end; y[1])
gather(x,I)=(s=0.0; for i in I; s+=x[i]; end; s)
function mm!(C,A,B); fill!(C,0); for j in axes(B,2),k in axes(A,2),i in axes(A,1); C[i,j]+=A[i,k]*B[k,j]; end; C[1]; end
function mmdot(A,B); s=0.0; for j in axes(B,2),i in axes(A,1); t=0.0; for k in axes(A,2); t+=A[i,k]*B[k,j]; end; s+=t; end; s; end
function stencil!(C,A); for j in 2:size(A,2)-1,i in 2:size(A,1)-1; C[i,j]=A[i-1,j]+A[i+1,j]+A[i,j-1]+A[i,j+1]-4A[i,j]; end; C[2,2]; end
function st3(T); s=0.0; for k in 2:29,j in 2:29,i in 2:29; s+=T[i-1,j,k]*T[i+1,j,k]+T[i,j-1,k]*T[i,j+1,k]+T[i,j,k-1]*T[i,j,k+1]; end; s; end
function spmv!(y,cp,rv,nz,x); fill!(y,0); for j in eachindex(x); xj=x[j]; for p in cp[j]:cp[j+1]-1; y[rv[p]]+=nz[p]*xj; end; end; y[1]; end
function lu!(A); m=size(A,1); for k in 1:m-1; p=1/A[k,k]; for i in k+1:m; A[i,k]*=p; end; for j in k+1:m, i in k+1:m; A[i,j]-=A[i,k]*A[k,j]; end; end; A[end]; end
trsv(A,b)=(b=copy(b); for j in axes(A,2); b[j]/=A[j,j]+2; for i in j+1:size(A,1); b[i]-=A[i,j]*b[j]; end; end; b[end])
countc(s)=(c=0; for ch in s; c+=ch=='e'; end; c)
bytesum(b)=(h=0x00000000; for i in eachindex(b); h=h*0x1f+b[i]; end; h)
rev(x)=(s=0.0; for i in length(x):-1:1; s+=x[i]*i; end; s)
strided(A)=(s=0.0; for i in axes(A,1),j in axes(A,2); s+=A[i,j]; end; s)
aos(st)=(s=0.0; for t in st; s+=t[1]*t[2]+t[3]; end; s)
insort(v)=(v=copy(v); for i in 2:length(v); t=v[i]; j=i; while j>1 && v[j-1]>t; v[j]=v[j-1]; j-=1; end; v[j]=t; end; v[1])
conv(x,k)=(s=0.0; for i in 1:length(x)-7; t=0.0; for j in 0:7; t+=x[i+j]*k[j+1]; end; s+=t*t; end; s)
bc!(y,x)=(y.=x.^2 .+3 .*x .- y; y[1])
function hist(I); h=zeros(Int,64); for i in I; h[(i&63)+1]+=1; end; h[1]; end
function fib(n); a=0; b=1; for i in 1:n; t=a+b; a=b; b=t; end; a; end
lev(a,b)=(d=collect(0:length(b)); for i in 1:length(a); p=d[1]; d[1]=i; for j in 1:length(b); q=d[j+1]; d[j+1]=min(q+1,d[j]+1,p+(a[i]!=b[j])); p=q; end; end; d[end])
K=["sum"=>()->sumb(x),"sum simd"=>()->sumib(x),"axpy"=>()->axpy!(y,1e-9,x),"gather"=>()->gather(x,I1),"matmul"=>()->mm!(C,A,B),"matmul dot"=>()->mmdot(A,B),"stencil 2d"=>()->stencil!(C,A),"stencil 3d"=>()->st3(T3),"sparse mv"=>()->spmv!(y,colptr,rowval,nz,x),"lu"=>()->lu!(copyto!(C,A)),"trsv"=>()->trsv(A,view(A,:,1)),"chars"=>()->countc(s),"byte hash"=>()->bytesum(by),"reverse"=>()->rev(x),"strided"=>()->strided(A),"tuples"=>()->aos(st),"insertsort"=>()->insort(v),"convolve"=>()->conv(x,view(x,1:8)),"broadcast"=>()->bc!(y,x),"histogram"=>()->hist(I1),"fib"=>()->fib(1000),"levenshtein"=>()->lev(view(by,1:300),view(by,400:699))]
function bench(f); f(); b=typemax(Int); t0=time_ns(); while time_ns()-t0<250_000_000; m=0x0; t=time_ns(); for _ in 1:3; f(); end; b=min(b,Int(time_ns()-t)); end; b/3000; end
for (k,f) in K; println(k,"\t",round(bench(f),digits=3)); end
