import { connections } from '../contract/connections';
import { on } from '../support/brokers';

on('postgres', connections);
