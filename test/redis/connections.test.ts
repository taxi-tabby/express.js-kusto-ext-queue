import { connections } from '../contract/connections';
import { on } from '../support/brokers';

on('redis', connections);
