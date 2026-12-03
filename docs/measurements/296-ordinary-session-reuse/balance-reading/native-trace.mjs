import {appendFile, mkdir} from 'node:fs/promises';
import {Cluster} from '../../../../tests/cluster/cluster.mjs';
const start=Cluster.prototype.start;
Cluster.prototype.start=async function(...args) {
 const previous=this.nodeEnvironment;
 this.nodeEnvironment=node=>({...previous?.(node),COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST:'1'});
 return start.apply(this,args);
};
const close=Cluster.prototype.close;
Cluster.prototype.close=async function(...args) {
 try {
  const logs=await this.compose(['logs','--no-color','--no-log-prefix',...this.nodes],{cleanup:true});
  await appendFile(process.env.COW296_TRACE_LOG,logs);
 } catch(error) {await appendFile(process.env.COW296_TRACE_LOG,String(error)+'\n');}
 for (const node of this.nodes) {
  try {
   await mkdir(process.env.COW296_CHILD_LOGS,{recursive:true});
   await this.compose(['cp',`${node}:/var/lib/coworkerd/logs`,`${process.env.COW296_CHILD_LOGS}/${node}`],{cleanup:true});
  } catch(error) {await appendFile(process.env.COW296_TRACE_LOG,`child logs ${node}: ${error}\n`);}
 }
 return close.apply(this,args);
};
