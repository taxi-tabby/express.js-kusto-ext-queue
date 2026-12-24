import { workers } from '../contract/workers';
import { on } from '../support/brokers';

on('postgres', workers);
